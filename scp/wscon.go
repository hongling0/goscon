package scp

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

type WsConn struct {
	conn       *websocket.Conn
	readBuffer bytes.Buffer
	remoteAddr net.Addr
}

func NewWsConn(conn *websocket.Conn, header http.Header) (net.Conn, error) {
	if configItemBool("ws.xff") {
		xff := header.Get("X-Forwarded-For")
		if xff != "" {
			addr = strings.TrimSpace(strings.Split(xff, ",")[0])
			if ip := net.ParseIP(addr); ip != nil {
				tcpAddr, err := net.ResolveTCPAddr("tcp", addr)
				if err == nil {
					return &WsConn{
						conn:       conn,
						readBuffer: *bytes.NewBufferString(""),
						remoteAddr: tcpAddr,
					}, nil
				}
			}
		}
	}
    netConn := conn.NetConn()
    return &WsConn{
        conn:       conn,
        readBuffer: *bytes.NewBufferString(""),
        remoteAddr: netConn.RemoteAddr(),
    }, nil
}

func (c *WsConn) Read(b []byte) (int, error) {
	if c.readBuffer.Len() > 0 {
		return c.readBuffer.Read(b)
	}
	for {
		mt, message, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				return 0, io.EOF
			}
			return 0, err
		}
		switch mt {
		case websocket.TextMessage, websocket.BinaryMessage:
			// 合并 Text 和 Binary 消息到数据流
		case websocket.CloseMessage:
			c.conn.WriteMessage(websocket.CloseMessage, message)
			c.conn.Close()
			return 0, io.EOF
		case websocket.PingMessage:
			if err := c.conn.WriteMessage(websocket.PongMessage, message); err != nil {
				return 0, err
			}
			continue
		case websocket.PongMessage:
			continue
		default:
			continue
		}

		copied := copy(b, message)
		if remaining := len(message) - copied; remaining > 0 {
			c.readBuffer.Write(message[copied:])
		}
		return copied, nil
	}
}

func (c *WsConn) Write(b []byte) (int, error) {
	err := c.conn.WriteMessage(websocket.BinaryMessage, b)
	if err != nil {
		return 0, err
	}
	return len(b), nil
}

func (c *WsConn) Close() error {
	return c.conn.Close()
}

func (c *WsConn) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

func (c *WsConn) RemoteAddr() net.Addr {
	return c.remoteAddr
}

func (c *WsConn) SetDeadline(t time.Time) error {
	return c.conn.UnderlyingConn().SetDeadline(t)
}

func (c *WsConn) SetReadDeadline(t time.Time) error {
	return c.conn.UnderlyingConn().SetReadDeadline(t)
}

func (c *WsConn) SetWriteDeadline(t time.Time) error {
	return c.conn.UnderlyingConn().SetWriteDeadline(t)
}
