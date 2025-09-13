package main

import (
	"errors"
	"net"
	"sync"

	"github.com/ejoy/goscon/scp"
	"github.com/xjdrew/glog"
)

var copyPool = sync.Pool{
	New: func() interface{} {
		return make([]byte, scp.NetBufferSize)
	},
}

type connPair struct {
	LocalConn  net.Conn // scp server <-> local server
	RemoteConn *SCPConn // client <-> scp server
}

func pump(key string, id int, tag string, dst net.Conn, src net.Conn, ch chan<- int) error {
	var err error
	var written, packets int
	buf := copyPool.Get().([]byte)
	defer copyPool.Put(buf)

	for {
		nr, er := src.Read(buf)
		if glog.V(2) {
			glog.Infof("recv packet: id=%d, tag=%s, addr=%s, sz=%d, err=%v", id, tag, src.RemoteAddr(), nr, er)
		}
		if nr > 0 {
			nw, ew := dst.Write(buf[0:nr])
			if glog.V(2) {
				glog.Infof("send packet: id=%d, tag=%s, addr=%s, sz=%d, err=%v", id, tag, dst.RemoteAddr(), nw, ew)
			}
			if nw > 0 {
				packets++
				written += nw
			}
			if ew != nil {
				err = ew
				break
			}
		}
		if er != nil {
			err = er
			break
		}
	}

	if err != nil {
		glog.Infof("%s pump: id=%d, tag=%s, src=%s, dst=%s, err=%v", key, id, tag, src.RemoteAddr(), dst.RemoteAddr(), err)
	}

	src.Close()
	dst.Close()

	ch <- written
	ch <- packets
	return err
}

func doPump(key string, id int, l net.Conn, r net.Conn) {
	glog.Infof("%s new: id=%d, client=%s->%s, server=%s->%s", key, id, r.RemoteAddr(),
		r.LocalAddr(), l.LocalAddr(), l.RemoteAddr())
	downloadCh := make(chan int)
	uploadCh := make(chan int)

	go pump(key, id, "c2s", l, r, downloadCh)
	go pump(key, id, "s2c", r, l, uploadCh)

	dlData := <-downloadCh
	dlPackets := <-downloadCh
	ulData := <-uploadCh
	ulPackets := <-uploadCh
	glog.Infof("%s remove: id=%d, client=%s, server=%s, c2s=%d/%d, s2c=%d/%d", key, id,
		r.RemoteAddr(), l.LocalAddr(), dlData, dlPackets, ulData, ulPackets)
}

func (p *connPair) Pump() {
	doPump("pair", p.RemoteConn.ID(), p.LocalConn, p.RemoteConn)
}

var errNoPair = errors.New("no pair")
var errClosed = errors.New("closed")