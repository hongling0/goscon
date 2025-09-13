package scp

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
)

// 32 bit flag definitions for SCPConn.
const (
	SCPFlagForbidForwardIP = 0x1
	SCPFlagDisableCipher = 0x3
	// ...
)

func b64decodeLeu64(src string) (v leu64, err error) {
	n := base64.StdEncoding.DecodedLen(len(src))
	if n < 8 {
		err = ErrIllegalMsg
		return
	}

	dst := make([]byte, n)
	if _, err = base64.StdEncoding.Decode(dst, []byte(src)); err != nil {
		return
	}

	v.Write(dst)
	return
}

func b64encodeLeu64(v leu64) string {
	return base64.StdEncoding.EncodeToString(v[:])
}

type handshakeMessage interface {
	marshal() []byte
	unmarshal([]byte) error
}

type NewConnReq struct {
	id           int
	key          leu64
	targetServer string
	// 32 bit flag for different extension, see SCPFlag
	flag int
}

func readId(line string) (sid int, id int, err error) {
	i := strings.IndexByte(line, '.')
	if i > 0 {
		if sid, err = strconv.Atoi(line[:i]); err != nil {
			return
		}
		if id, err = strconv.Atoi(line[i+1:]); err != nil {
			return
		}
	} else {
		sid = 0
		if id, err = strconv.Atoi(line); err != nil {
			return
		}
	}
	return sid, id, nil
}

func (r *NewConnReq) marshal() []byte {
	s := fmt.Sprintf("%d\n%s\n%s\n%d", r.id, b64encodeLeu64(r.key), r.targetServer, r.flag)
	return []byte(s)
}

func (r *NewConnReq) unmarshal(s []byte) (err error) {
	lines := strings.Split(string(s), "\n")
	if len(lines) < 2 {
		err = ErrIllegalMsg
		return
	}

	if r.id, err = strconv.Atoi(lines[0]); err != nil {
		return
	}

	if r.key, err = b64decodeLeu64(lines[1]); err != nil {
		return
	}

	if len(lines) >= 3 {
		r.targetServer = lines[2]
	}

	if len(lines) >= 4 {
		if r.flag, err = strconv.Atoi(lines[3]); err != nil {
			return
		}
	}
	return
}

type newConnResp struct {
	id  int
	sid int
	key leu64
}

func (r *newConnResp) marshal() []byte {
	s := fmt.Sprintf("%d.%d\n%s", r.sid, r.id, b64encodeLeu64(r.key))
	return []byte(s)
}

func (r *newConnResp) unmarshal(s []byte) (err error) {
	lines := strings.Split(string(s), "\n")
	if len(lines) < 2 {
		err = ErrIllegalMsg
		return
	}

	if r.sid, r.id, err = readId(lines[0]); err != nil {
		return
	}

	if r.key, err = b64decodeLeu64(lines[1]); err != nil {
		return
	}
	return
}

type ReuseConnReq struct {
	id         int
	sid        int
	handshakes int // reuse times
	received   uint32
	sum        leu64 // checksum
}

func (r *ReuseConnReq) verifySum(secret leu64) bool {
	// s := fmt.Sprintf("%d\n%d\n%d\n%d\n", r.id, r.sid, r.handshakes, r.received)
	s := fmt.Sprintf("%d.%d\n%d\n%d\n", r.sid, r.id, r.handshakes, r.received)
	sum := hmac(hash([]byte(s)), secret)
	return bytes.Equal(r.sum[:], sum[:])
}

//func (r *ReuseConnReq) setSum(secret leu64) {
//	// s := fmt.Sprintf("%d\n%d\n%d\n%d\n", r.id, r.sid, r.handshakes, r.received)
//	s := fmt.Sprintf("%d.%d\n%d\n%d\n", r.sid, r.id, r.handshakes, r.received)
//	r.sum = hmac(hash([]byte(s)), secret)
//}

func (r *ReuseConnReq) marshal() []byte {
	s := fmt.Sprintf("%d.%d\n%d\n%d\n%s", r.sid, r.id, r.handshakes, r.received, b64encodeLeu64(r.sum))
	return []byte(s)
}

func (r *ReuseConnReq) unmarshal(s []byte) (err error) {
	lines := strings.Split(string(s), "\n")
	if len(lines) < 4 {
		err = ErrIllegalMsg
		return
	}

	if r.sid, r.id, err = readId(lines[0]); err != nil {
		return
	}

	if r.handshakes, err = strconv.Atoi(lines[1]); err != nil {
		return
	}

	var received uint64
	if received, err = strconv.ParseUint(string(lines[2]), 10, 32); err != nil {
		return
	}
	r.received = uint32(received)

	if r.sum, err = b64decodeLeu64(lines[3]); err != nil {
		return
	}

	return nil
}

type reuseConnResp struct {
	received uint32
	code     int
}

func (r *reuseConnResp) marshal() []byte {
	s := fmt.Sprintf("%d\n%d", r.received, r.code)
	return []byte(s)
}

func (r *reuseConnResp) unmarshal(s []byte) (err error) {
	lines := strings.Split(string(s), "\n")
	if len(lines) < 2 {
		err = ErrIllegalMsg
		return
	}

	var received uint64
	if received, err = strconv.ParseUint(string(lines[0]), 10, 32); err != nil {
		return
	}
	r.received = uint32(received)

	if r.code, err = strconv.Atoi(lines[1]); err != nil {
		return
	}
	return nil
}

type serverReq struct {
	msg handshakeMessage
}

func (r *serverReq) marshal() []byte {
	panic("serverReq marshal")
}

func (r *serverReq) unmarshal(s []byte) error {
	if s[0] == '0' && s[1] == '\n' {
		var nq NewConnReq
		if err := nq.unmarshal(s); err != nil {
			return err
		}
		r.msg = &nq
	} else {
		var rq ReuseConnReq
		if err := rq.unmarshal(s); err != nil {
			return err
		}
		r.msg = &rq
	}
	return nil
}
