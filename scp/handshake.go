package scp

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
	"time"

	"github.com/xjdrew/glog"
)

func writeRecord(c net.Conn, msg handshakeMessage) error {
	data := msg.marshal()
	sz := uint16(len(data))

	w := bufio.NewWriter(c)
	err := binary.Write(w, binary.BigEndian, sz)
	if err != nil {
		return err
	}

	if _, err := w.Write(data); err != nil {
		return err
	}

	return w.Flush()
}

func readRecord(c net.Conn, msg handshakeMessage) error {
	var sz uint16
	if err := binary.Read(c, binary.BigEndian, &sz); err != nil {
		return err
	}

	buf := defaultBufferPool.Get(int(sz))
	defer defaultBufferPool.Put(buf)

	b := buf.Bytes()[:sz]
	if _, err := io.ReadFull(c, b); err != nil {
		return err
	}

	if err := msg.unmarshal(b); err != nil {
		return err
	}
	return nil
}

func ServerReuseRemote(l net.Conn, r net.Conn, rq *ReuseConnReq) error {
	if err := writeRecord(l, rq); err != nil {
		return err
	}
	var rp reuseConnResp
	if err := readRecord(l, &rp); err != nil {
		return err
	}
	if err := writeRecord(r, &rp); err != nil {
		return err
	}
	if err := newError(rp.code); err != nil {
		return err
	}
	return nil
}

func ServerHandshakeFinish(c net.Conn) {
	c.SetDeadline(zeroTime)
}

func ServerHandshake(ss SCPServer, c net.Conn) error {
	if HandshakeTimeout > 0 {
		c.SetDeadline(time.Now().Add(HandshakeTimeout))
	}

	var sq serverReq
	if err := readRecord(c, &sq); err != nil {
		glog.Errorf("ServerHandshake failed: new_client=%s err=%s", c.RemoteAddr(), err.Error())
		c.Close()
		return err
	}
	switch q := sq.msg.(type) {
	case *NewConnReq:
		scon := Server(c, &Config{ScpServer: ss})
		return ss.OnNewConn(scon, q)
	case *ReuseConnReq:
		if q.sid == 0 || q.sid == ss.SelfID() {
			scon := Server(c, &Config{ScpServer: ss})
			return ss.OnReuseConn(scon, q)
		} else {
			q.sid = ss.SelfID()
			return ss.OnRemoteConn(c, q.id, 1, q)
		}
	}
	return nil
}
