package main

import (
	"fmt"
	"net"
	"net/http"
	"sync"

	"github.com/ejoy/goscon/scp"
	"github.com/ejoy/goscon/upstream"
	"github.com/gorilla/websocket"
	"github.com/xjdrew/glog"
)

// SCPWSServer implements scp.SCPWSServer
type SCPWSServer struct {
	idAllocator *scp.IDAllocator

	connPairMutex sync.Mutex
	connPairs     map[int]*connPair
}

var defaultWSServer = &SCPWSServer{
	idAllocator: scp.NewIDAllocator(1),
	connPairs:   make(map[int]*connPair),
}

func (ss *SCPWSServer) SelfID() int {
	return upstream.SelfID()
}

// AcquireID implments scp.SCPWSServer interface
func (ss *SCPWSServer) AcquireID() int {
	return ss.idAllocator.AcquireID()
}

// ReleaseID implments scp.SCPWSServer interface
func (ss *SCPWSServer) ReleaseID(id int) {
	ss.idAllocator.ReleaseID(id)
}

// QueryByID implments scp.SCPWSServer interface
func (ss *SCPWSServer) QueryByID(id int) *scp.Conn {
	ss.connPairMutex.Lock()
	defer ss.connPairMutex.Unlock()
	pair := ss.connPairs[id]
	if pair != nil {
		return pair.RemoteConn.Conn
	}
	return nil
}

func (ss *SCPWSServer) addConnPair(id int, pair *connPair) {
	ss.connPairMutex.Lock()
	defer ss.connPairMutex.Unlock()
	if _, ok := ss.connPairs[id]; ok {
		glog.Errorf("pair id conflict: id=%d", id)
		panic(id)
	}
	ss.connPairs[id] = pair
}

func (ss *SCPWSServer) removeConnPair(id int) {
	ss.connPairMutex.Lock()
	defer ss.connPairMutex.Unlock()
	delete(ss.connPairs, id)
}

func (ss *SCPWSServer) getConnPair(id int) *connPair {
	ss.connPairMutex.Lock()
	defer ss.connPairMutex.Unlock()
	return ss.connPairs[id]
}

func (ss *SCPWSServer) OnReuseConn(scon *scp.Conn, rq *scp.ReuseConnReq) error {
	if err := scon.ServerReuseHandshake(rq); err != nil {
		scon.Close()
		connectionReuseFails.Inc()

		glog.Errorf("pair reuse failed: id=0, new_client=%s, err=%s", scon.RemoteAddr(), err.Error())
		return err
	}
	scp.ServerHandshakeFinish(scon)

	id := scon.ID()
	pair := ss.getConnPair(id)

	connectionResend.Observe(float64(scon.ReuseState()))

	if pair == nil {
		scon.Close()
		connectionReuseFails.Inc()

		glog.Errorf("pair reuse failed: id=%d, new_client=%s, err=no pair", id, scon.RemoteAddr())
		return errNoPair
	}

	oldClientAddr := pair.RemoteConn.RemoteAddr()
	if !pair.RemoteConn.ReplaceConn(scon) {
		scon.Close()
		connectionReuseFails.Inc()

		glog.Errorf("pair reuse failed: id=%d, old_client=%s, new_client=%s, err=closed", id, oldClientAddr, scon.RemoteAddr())
		return errClosed
	}

	glog.Infof("pair reuse: id=%d, old_client=%s, new_client=%s", id, oldClientAddr, scon.RemoteAddr())

	connectionReuses.Inc()
	return nil
}

func (ss *SCPWSServer) newUpstreamConn(scon *scp.Conn) (net.Conn, error) {
	return upstream.NewConn(scon)
}

func (ss *SCPWSServer) OnNewConn(scon *scp.Conn, rq *scp.NewConnReq) error {
	if err := scon.ServerNewHandshake(rq); err != nil {
		scon.Close()
		upstreamErrors.Inc()

		glog.Errorf("pair ServerNewHandshake failed: new_client=%s err=%s", scon.RemoteAddr(), err.Error())
		return err
	}
	id := scon.ID()
	defer ss.ReleaseID(id)

	connPair := &connPair{}
	connPair.RemoteConn = NewSCPConn(scon)

	// hold conn pair for reuse
	ss.addConnPair(id, connPair)
	defer ss.removeConnPair(id)

	localConn, err := ss.newUpstreamConn(scon)
	if err != nil {
		scon.Close()
		upstreamErrors.Inc()

		glog.Errorf("upstream new conn failed: id=%d, client=%s, err=%s", id, scon.RemoteAddr(), err.Error())
		return err
	}
	scp.ServerHandshakeFinish(scon)

	connPair.LocalConn = localConn
	connPair.Pump()
	return nil
}

func (ss *SCPWSServer) OnRemoteConn(r net.Conn, id int, sid int, rq *scp.ReuseConnReq) (err error) {
	var l net.Conn
	header := http.Header{}
	header.Set("X-Real-IP", r.RemoteAddr().String())
	header.Add("X-Forwarded-For", r.RemoteAddr().String())

	if l, err = upstream.NewProxyWcConn(fmt.Sprintf("proxy_%d", sid), header); err != nil {
		r.Close()
		glog.Errorf("tran connect failed: id=%d, client=%s, err=%s", id, r.RemoteAddr(), err.Error())
		return err
	}
	if err = scp.ServerReuseRemote(l, r, rq); err != nil {
		r.Close()
		glog.Errorf("tran reuse failed: id=%d, client=%s, err=%s", id, r.RemoteAddr(), err.Error())
		return err
	}
	scp.ServerHandshakeFinish(r)
	doPump("tran", id, l, r)
	return nil
}

func (ss *SCPWSServer) handleConn(conn net.Conn) {
	connectionAccepts.Inc()

	defer func() {
		connectionCloses.Inc()
		if err := recover(); err != nil {
			glog.Errorf("goroutine failed:%v", err)
			glog.Errorf("stacks: %s", stacks(false))
		}
	}()
	// addr := conn.RemoteAddr().String()
	if err := scp.ServerHandshake(ss, conn); err != nil {
		// glog.Errorf("scp handshake faield: client=%s, err=%s", addr, err.Error())
		metricOnHandshakeError(err)
		return
	}
}

var upgrader = websocket.Upgrader{}

func (ss *SCPWSServer) websocket_starter(w http.ResponseWriter, r *http.Request) {
	c, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		glog.Errorf("upgrade:", err)
		return
	}
	defer c.Close()

	conn, err := scp.NewWsConn(c, r.Header, configItemBool("ws_option.xff"))
	ss.handleConn(conn)
}

func (ss *SCPWSServer) Serve(l net.Listener) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/", ss.websocket_starter)
	err := http.Serve(l, mux)
	return err
}
