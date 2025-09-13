package scp

import (
	"crypto/rc4"
	"io"
	"net"
	"sync"
	"time"

	"github.com/ejoy/goscon/dh64"
	"github.com/xjdrew/glog"
)

var zeroTime time.Time

type cipherConnReader struct {
	sync.Mutex
	rd     io.Reader
	cipher *rc4.Cipher
	count  int // bytes read
	open    bool
}

type cipherConnWriter struct {
	sync.Mutex
	wr     io.Writer
	cipher *rc4.Cipher
	count  int // bytes writed
	open    bool
}

func genRC4Key(v1 leu64, v2 leu64, key []byte) {
	h := hmac(v1, v2)
	copy(key, h[:])
}

func (c *cipherConnReader) SetReader(rd io.Reader) {
	c.Lock()
	defer c.Unlock()
	c.rd = rd
}

func (c *cipherConnReader) GetBytesReceived() int {
	return c.count
}

func (c *cipherConnReader) Read(p []byte) (n int, err error) {
	c.Lock()
	defer c.Unlock()
	n, err = c.rd.Read(p)
	if err != nil {
		return
	}
	if c.open {
		c.cipher.XORKeyStream(p[:n], p[:n])
	}
	c.count += n
	return
}

func (c *cipherConnWriter) SetWriter(wr io.Writer) {
	c.Lock()
	defer c.Unlock()
	c.wr = wr
}

func (c *cipherConnWriter) GetBytesSent() int {
	return c.count
}

func (c *cipherConnWriter) Write(b []byte) (int, error) {
	c.Lock()
	defer c.Unlock()

	sz := len(b)
	if c.open {
		buf := defaultBufferPool.Get(sz)
		defer defaultBufferPool.Put(buf)

		space := buf.Bytes()[:sz]
		c.cipher.XORKeyStream(space, b)
		c.count += sz
		_, err := c.wr.Write(space)
		return sz, err
	} else {
		c.count += sz
		_, err := c.wr.Write(b)
		return sz, err
	}
}

func deepCopyCipherConnReader(in *cipherConnReader) *cipherConnReader {
	return &cipherConnReader{
		cipher: &(*in.cipher),
		count:  in.count,
		open: in.open,
	}
}

func deepCopyCipherConnWriter(out *cipherConnWriter) *cipherConnWriter {
	return &cipherConnWriter{
		cipher: &(*out.cipher),
		count:  out.count,
		open: out.open,
	}
}

func newCipherConnReader(secret leu64, open bool) *cipherConnReader {
	b := defaultBufferPool.Get(32)
	defer defaultBufferPool.Put(b)
	key := b.Bytes()[:32]

	genRC4Key(secret, toLeu64(0), key[0:8])
	genRC4Key(secret, toLeu64(1), key[8:16])
	genRC4Key(secret, toLeu64(2), key[16:24])
	genRC4Key(secret, toLeu64(3), key[24:32])

	c, _ := rc4.NewCipher(key)
	return &cipherConnReader{
		cipher: c,
		open: open,
	}
}

func newCipherConnWriter(secret leu64, open bool) *cipherConnWriter {
	b := defaultBufferPool.Get(32)
	defer defaultBufferPool.Put(b)
	key := b.Bytes()[:32]

	genRC4Key(secret, toLeu64(0), key[0:8])
	genRC4Key(secret, toLeu64(1), key[8:16])
	genRC4Key(secret, toLeu64(2), key[16:24])
	genRC4Key(secret, toLeu64(3), key[24:32])

	c, _ := rc4.NewCipher(key)
	return &cipherConnWriter{
		cipher: c,
		open: open,
	}
}

// Conn .
type Conn struct {
	// constant
	conn   net.Conn
	config *Config

	connMutex  sync.Mutex
	connErr    error
	handshaked bool // handshake finish flag
	frozen     bool // if conn is frozen, read/write will failed immediately

	// half conn
	in  *cipherConnReader
	out *cipherConnWriter

	// reuse
	id         int
	handshakes int
	secret     leu64

	reuseBuffer *loopBuffer

	reused bool // reused conn
	resend int  // resend data length
}

func (c *Conn) initNewConn(id int, secret leu64, opencipher bool) {
	c.id = id
	c.secret = secret
	c.reuseBuffer = defaultLoopBufferPool.Get()

	c.in = newCipherConnReader(c.secret, opencipher)
	c.out = newCipherConnWriter(c.secret, opencipher)
	c.in.SetReader(c.conn)
	c.out.SetWriter(io.MultiWriter(c.reuseBuffer, c.conn))

	c.reused = false
}

// copy status to new conn
func (c *Conn) spawn(new *Conn) bool {
	c.connMutex.Lock()
	defer c.connMutex.Unlock()
	c.freeze()

	if c.reuseBuffer == nil { // c is closed
		return false
	}

	// not reading
	c.in.Lock()
	c.in.Unlock()

	// not writing
	c.out.Lock()
	c.out.Unlock()

	new.id = c.id
	new.secret = c.secret

	reuseBuffer := defaultLoopBufferPool.Get()
	c.reuseBuffer.CopyTo(reuseBuffer)
	new.reuseBuffer = reuseBuffer
	new.in = deepCopyCipherConnReader(c.in)
	new.out = deepCopyCipherConnWriter(c.out)
	new.in.SetReader(new.conn)
	new.out.SetWriter(io.MultiWriter(new.reuseBuffer, new.conn))

	new.reused = true
	return true
}

func (c *Conn) ServerReuseHandshake(rq *ReuseConnReq) error {
	c.connMutex.Lock()
	defer c.connMutex.Unlock()
	if c.handshaked {
		return c.connErr
	}
	diff := 0
	rp := &reuseConnResp{
		received: 0,
		code:     SCPStatusOK,
	}
OuterLoop:
	for {
		oldConn := c.config.ScpServer.QueryByID(rq.id)
		if oldConn == nil {
			rp.code = SCPStatusIDNotFound
			break OuterLoop
		}

		if !rq.verifySum(oldConn.secret) {
			rp.code = SCPStatusUnauthorized
			break OuterLoop
		}

		if oldConn.handshakes >= rq.handshakes {
			rp.code = SCPStatusExpired
			break OuterLoop
		}
		c.handshakes = rq.handshakes

		// all check pass, spawn new conn
		if !oldConn.spawn(c) {
			rp.code = SCPStatusIDNotFound
			break OuterLoop
		}

		diff = c.out.GetBytesSent() - int(rq.received)
		if diff < 0 || diff > c.reuseBuffer.Len() {
			rp.code = SCPStatusNotAcceptable
			break OuterLoop
		}

		rp.received = uint32(c.in.GetBytesReceived())
		break OuterLoop
	}

	if err := writeRecord(c.conn, rp); err != nil {
		return err
	}

	if err := newError(rp.code); err != nil {
		return err
	}

	if diff > 0 {
		lastBytes, err := c.reuseBuffer.ReadLastBytes(int(diff))
		if err != nil {
			return err
		}

		if _, err = c.conn.Write(lastBytes); err != nil {
			return err
		}

		if glog.V(1) {
			glog.Infof("server retrans packets: addr=%s sz=%d", c.conn.RemoteAddr(), diff)
		}
		c.resend = diff
	}
	c.handshaked = true
	return nil
}

func (c *Conn) ServerNewHandshake(nq *NewConnReq) error {
	c.connMutex.Lock()
	defer c.connMutex.Unlock()
	if c.handshaked {
		return c.connErr
	}
	priKey := dh64.PrivateKey()
	pubKey := dh64.PublicKey(priKey)

	id := c.config.ScpServer.AcquireID()
	np := &newConnResp{
		id:  id,
		sid: c.config.ScpServer.SelfID(),
		key: toLeu64(pubKey),
	}

	if err := writeRecord(c.conn, np); err != nil {
		c.config.ScpServer.ReleaseID(id)
		return err
	}

	secret := dh64.Secret(priKey, nq.key.Uint64())
	c.initNewConn(id, toLeu64(secret), nq.flag&SCPFlagDisableCipher > 0)

	// set preferred target
	c.config.TargetServer = nq.targetServer
	// set config flag
	c.config.Flag = nq.flag
	c.handshaked = true
	return nil
}

func (c *Conn) setConnErr(err error) {
	if c.connErr == nil {
		c.connErr = err
	}
}

// Write writes data to the connection and cache in reuseBuffer
// even failed to write to the connection, the data should still be cached
func (c *Conn) Write(b []byte) (int, error) {
	// if err := c.Handshake(); err != nil {
	// 	return 0, err
	// }
	if !c.handshaked {
		panic("no Handshake")
	}
	return c.out.Write(b)
}

// Read can be made to time out and return a net.Error with Timeout() == true
// after a fixed time limit; see SetDeadline and SetReadDeadline.
func (c *Conn) Read(b []byte) (int, error) {
	// if err := c.Handshake(); err != nil {
	// 	return 0, err
	// }
	if !c.handshaked {
		panic("no Handshake")
	}

	if len(b) == 0 {
		return 0, nil
	}
	return c.in.Read(b)
}

// LocalAddr returns the local network address.
func (c *Conn) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

// RemoteAddr returns the remote network address.
func (c *Conn) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

// SetDeadline sets the read and write deadlines associated with the connection.
// A zero value for t means Read and Write will not time out.
// After a Write has timed out, the TLS state is corrupt and all future writes will return the same error.
func (c *Conn) SetDeadline(t time.Time) error {
	return c.conn.SetDeadline(t)
}

// SetReadDeadline sets the read deadline on the underlying connection.
// A zero value for t means Read will not time out.
func (c *Conn) SetReadDeadline(t time.Time) error {
	return c.conn.SetReadDeadline(t)
}

// SetWriteDeadline sets the write deadline on the underlying connection.
// A zero value for t means Write will not time out.
// After a Write has timed out, the TLS state is corrupt and all future writes will return the same error.
func (c *Conn) SetWriteDeadline(t time.Time) error {
	return c.conn.SetWriteDeadline(t)
}

func (c *Conn) freeze() {
	if c.frozen {
		return
	}
	c.frozen = true

	err := c.conn.Close()
	if err == nil {
		err = io.ErrClosedPipe
	}
	c.setConnErr(err)
}

// Freeze make conn frozen, and wait for resue
func (c *Conn) Freeze() {
	c.connMutex.Lock()
	defer c.connMutex.Unlock()
	c.freeze()
}

// Close closes raw conn and releases all resources. After close, c can't be reused.
func (c *Conn) Close() error {
	c.connMutex.Lock()
	defer c.connMutex.Unlock()
	c.freeze()

	if c.reuseBuffer != nil {
		defaultLoopBufferPool.Put(c.reuseBuffer)
		c.reuseBuffer = nil
	}
	return nil
}

// ID .
func (c *Conn) ID() int {
	return c.id
}

// IsReused .
func (c *Conn) IsReused() bool {
	return c.reused
}

// ReuseState .
func (c *Conn) ReuseState() int {
	return c.resend
}

// IsServerConn .
func (c *Conn) IsServerConn() bool {
	return c.config.ScpServer != nil
}

// TargetServer .
func (c *Conn) TargetServer() string {
	return c.config.TargetServer
}

// ForbidForwardIP .
func (c *Conn) ForbidForwardIP() bool {
	return c.config.Flag&SCPFlagForbidForwardIP > 0
}
