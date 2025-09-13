package main

import (
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/ejoy/goscon/scp"
	"github.com/ejoy/goscon/upstream"
	"github.com/xjdrew/glog"
)

// SCPServer implements scp.SCPServer
type SCPServer struct {
	idAllocator *scp.IDAllocator

	connPairMutex sync.Mutex
	connPairs     map[int]*connPair
}

var defaultServer = &SCPServer{
	idAllocator: scp.NewIDAllocator(1),
	connPairs:   make(map[int]*connPair),
}

func (ss *SCPServer) SelfID() int {
	return upstream.SelfID()
}

// AcquireID implments scp.SCPServer interface
func (ss *SCPServer) AcquireID() int {
	return ss.idAllocator.AcquireID()
}

// ReleaseID implments scp.SCPServer interface
func (ss *SCPServer) ReleaseID(id int) {
	ss.idAllocator.ReleaseID(id)
}

// QueryByID implments scp.SCPServer interface
func (ss *SCPServer) QueryByID(id int) *scp.Conn {
	ss.connPairMutex.Lock()
	defer ss.connPairMutex.Unlock()
	pair := ss.connPairs[id]
	if pair != nil {
		return pair.RemoteConn.Conn
	}
	return nil
}

func (ss *SCPServer) addConnPair(id int, pair *connPair) {
	ss.connPairMutex.Lock()
	defer ss.connPairMutex.Unlock()
	if _, ok := ss.connPairs[id]; ok {
		glog.Errorf("pair id conflict: id=%d", id)
		panic(id)
	}
	ss.connPairs[id] = pair
}

func (ss *SCPServer) removeConnPair(id int) {
	ss.connPairMutex.Lock()
	defer ss.connPairMutex.Unlock()
	delete(ss.connPairs, id)
}

func (ss *SCPServer) getConnPair(id int) *connPair {
	ss.connPairMutex.Lock()
	defer ss.connPairMutex.Unlock()
	return ss.connPairs[id]
}

func (ss *SCPServer) OnReuseConn(scon *scp.Conn, rq *scp.ReuseConnReq) error {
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

func (ss *SCPServer) newUpstreamConn(scon *scp.Conn) (net.Conn, error) {
	return upstream.NewConn(scon)
}

func (ss *SCPServer) OnNewConn(scon *scp.Conn, rq *scp.NewConnReq) error {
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

func (ss *SCPServer) OnRemoteConn(r net.Conn, id int, sid int, rq *scp.ReuseConnReq) (err error) {
	var l net.Conn
	if l, err = upstream.NewProxyConn(fmt.Sprintf("proxy_%d", sid)); err != nil {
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

func (ss *SCPServer) handleConn(conn net.Conn) {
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

// Serve accepts incoming connections on the Listener l
func (ss *SCPServer) Serve(l net.Listener) error {
	addr := l.Addr().String()
	glog.Infof("serve: addr=%s", addr)

	var tempDelay time.Duration // how long to sleep on accept failure
	for {
		conn, err := l.Accept()
		if err != nil {
			connectionAcceptFails.Inc()

			if opErr, ok := err.(*net.OpError); ok && opErr.Temporary() {
				if tempDelay == 0 {
					tempDelay = 5 * time.Millisecond
				} else {
					tempDelay *= 2
				}
				if max := 1 * time.Second; tempDelay > max {
					tempDelay = max
				}
				glog.Errorf("accept connection failed: addr=%s, err=%s, will retry in %v seconds", addr, err, tempDelay)
				time.Sleep(tempDelay)
				continue
			}
			glog.Errorf("accept failed: addr=%s, err=%s", addr, err.Error())
			return err
		}
		tempDelay = 0
		if glog.V(1) {
			glog.Infof("accept new connection: client=%s", conn.RemoteAddr())
		}

		go ss.handleConn(conn)
	}
}
