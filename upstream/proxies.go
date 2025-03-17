package upstream

import (
	"fmt"
	"math/rand"
	"net"
	"net/http"

	"github.com/ejoy/goscon/scp"
	"github.com/xjdrew/glog"
)

var proxyUpstreams upstreams

// NewConn creates a new connection to target server, pair with remoteConn
func NewProxyConn(tserver string) (conn net.Conn, err error) {
	var u = &proxyUpstreams
	host := u.GetHost(tserver)
	if host == nil {
		err = ErrNoHost
		glog.Errorf("get host <%s> failed: %s", tserver, err.Error())
		return
	}

	rand.Shuffle(len(host.addrs), func(i, j int) { host.addrs[i], host.addrs[j] = host.addrs[j], host.addrs[i] })
	for _, addr := range host.addrs {
		conn, err = net.DialTCP("tcp", nil, addr)
		if err == nil {
			break
		}
	}
	if err != nil {
		glog.Errorf("connect to <%s> failed: %s", host.Addr, err.Error())
		return
	}

	if err != nil {
		conn.Close()
		return
	}
	return
}

func NewProxyWcConn(tserver string, header http.Header) (conn *scp.WcConn, err error) {
	var u = &proxyUpstreams
	host := u.GetHost(tserver)
	if host == nil {
		err = ErrNoHost
		glog.Errorf("get host <%s> failed: %s", tserver, err.Error())
		return
	}

	rand.Shuffle(len(host.addrs), func(i, j int) { host.addrs[i], host.addrs[j] = host.addrs[j], host.addrs[i] })

	for _, addr := range host.addrs {
		conn, err = scp.DialWcConn(fmt.Sprintf("ws://%s", addr.String()), header)
		if err == nil {
			break
		}
	}
	if err != nil {
		glog.Errorf("connect to <%s> failed: %s", host.Addr, err.Error())
		return
	}

	if err != nil {
		conn.Close()
		return
	}
	return
}

// SetOption sets option
func SetProxyOption(option *Option) {
	proxyUpstreams.SetOption(option)
}

// UpdateHosts refresh backend hosts list
func UpdateProxyHosts(option *Option, hosts []Host) error {
	return proxyUpstreams.UpdateHosts(option, hosts)
}

var sid int

func SetSelfID(_sid int) {
	sid = _sid
}

func SelfID() int {
	return sid
}
