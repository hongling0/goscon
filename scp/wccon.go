package scp

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

type WcConn struct {
	conn       *websocket.Conn
	readBuffer bytes.Buffer
}

func DialWcConn(urlstr string, requestHeader http.Header) (*WcConn, error) {
	conn, _, err := websocket.DefaultDialer.Dial(urlstr, requestHeader)
	if err != nil {
		return nil, err
	}
	return &WcConn{
		conn:       conn,
		readBuffer: *bytes.NewBufferString(""),
	}, nil
}

func (c *WcConn) Read(b []byte) (int, error) {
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

func (c *WcConn) Write(b []byte) (int, error) {
	err := c.conn.WriteMessage(websocket.BinaryMessage, b)
	if err != nil {
		return 0, err
	}
	return len(b), nil
}

func (c *WcConn) Close() error {
	return c.conn.Close()
}

func (c *WcConn) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

func (c *WcConn) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

func (c *WcConn) SetDeadline(t time.Time) error {
	return c.conn.UnderlyingConn().SetDeadline(t)
}

func (c *WcConn) SetReadDeadline(t time.Time) error {
	return c.conn.UnderlyingConn().SetReadDeadline(t)
}

func (c *WcConn) SetWriteDeadline(t time.Time) error {
	return c.conn.UnderlyingConn().SetWriteDeadline(t)
}
