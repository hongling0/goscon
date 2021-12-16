package upstream

import (
	"math/rand"
	"net"

	"github.com/ejoy/goscon/scp"
	"github.com/xjdrew/glog"
)

// NewConn creates a new connection to target server, pair with remoteConn
func newUpstreamConn(u *upstreams, remoteConn *scp.Conn) (conn net.Conn, err error) {
	tserver := remoteConn.TargetServer()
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

	if err = OnAfterConnected(conn, remoteConn); err != nil {
		conn.Close()
		conn = nil
	}
	return
}

var defaultUpstreams upstreams

// SetOption sets option
func SetOption(option *Option) {
	defaultUpstreams.SetOption(option)
}

// UpdateHosts refresh backend hosts list
func UpdateHosts(option *Option, hosts []Host) error {
	return defaultUpstreams.UpdateHosts(option, hosts)
}

// NewConn create a new connection, pair with remoteConn
func NewConn(remoteConn *scp.Conn) (conn net.Conn, err error) {
	return newUpstreamConn(&defaultUpstreams, remoteConn)
}
