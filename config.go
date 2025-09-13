package main

import (
	"bytes"
	"errors"
	"fmt"
	"io/ioutil"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ejoy/goscon/scp"
	"github.com/ejoy/goscon/upstream"
	"github.com/spf13/viper"
	"github.com/xjdrew/glog"
	yaml "gopkg.in/yaml.v2"
)

var (
	configMu    sync.Mutex
	configCache map[string]interface{}
)

// ErrInvalidConfig .
var ErrInvalidConfig = errors.New("invalid config")

// init default configure
func init() {
	viper.SetDefault("manager", "127.0.0.1:6620") // manager: listen address, 为空表示不启用管理功能

	viper.SetDefault("tcp", "0.0.0.0:1248") // listen tcp: yes
	viper.SetDefault("ws", "0.0.0.0:8088") // listen tcp: yes
	
	viper.SetDefault("ws_option.xff", true) // listen tcp: yes

	viper.SetDefault("scp.handshake_timeout", 30) // scp handshake_timeout: 30s, scp握手超时时间
	viper.SetDefault("scp.reuse_time", 30)        // scp reuse_time: 30s, 客户端断开后，等待重用的时间
	viper.SetDefault("scp.reuse_buffer", 65536)   // scp reuse_buffer: 64kb, 等待重连期间，缓存发送给客户端的数据；合理值为reuse_time*流量速度
	viper.SetDefault("scp.rc4", false)   // scp reuse_buffer: 64kb, 等待重连期间，缓存发送给客户端的数据；合理值为reuse_time*流量速度

	viper.SetDefault("tcp_option.read_timeout", 0)        // tcp read_timeout: 0, never timeout
	viper.SetDefault("tcp_option.keepalive", true)        // tcp keepalive: true
	viper.SetDefault("tcp_option.keepalive_interval", 60) // tcp keepalive_interval: 60s
	viper.SetDefault("upstream_option.net", "tcp")        // upstream net: tcp,  默认使用 tcp 连接后端服务器，可以指定使用 scp 协议保证连接自动重连。

	viper.SetDefault("ws.xff", true)        // ws xff: true,  尝试从X-Forwarded-For获取远端地址。

	configCache = make(map[string]interface{})
}

func marshalConfigFile() (s string) {
	c := viper.AllSettings()
	b, err := yaml.Marshal(c)
	if err != nil {
		glog.Errorf("marshal failed: err=%s", err.Error())
		return
	}
	// print current config
	s = fmt.Sprintf(`####### goscon configuration #######
# config file %s
%s
####### end #######`, viper.ConfigFileUsed(), string(b))
	return
}

func ReadConfig(configFile string) (err error) {
	if configFile == "" {
		if glog.V(3) {
			glog.Error("no config file used")
		}
		return ErrInvalidConfig
	}

	if strings.HasPrefix(configFile, "http") {
		rsp, err := http.Get(configFile)
		if err != nil {
			glog.Errorf("http request failed: %s", err.Error())
			return ErrInvalidConfig
		}
		if rsp.StatusCode != 200 {
			glog.Errorf("HTTP %d", rsp.StatusCode)
			return ErrInvalidConfig
		}
		defer rsp.Body.Close()
		if err != nil {
			glog.Errorf("http response failed: %s", err.Error())
			return ErrInvalidConfig
		}
		body, err := ioutil.ReadAll(rsp.Body)
		if err != nil {
			glog.Errorf("http read response failed: %s", err.Error())
			return ErrInvalidConfig
		}
		if err = viper.ReadConfig(bytes.NewBuffer(body)); err != nil {
			glog.Errorf("read configuration failed: %s", err.Error())
			return ErrInvalidConfig
		}
	} else {
		if err = viper.ReadInConfig(); err != nil {
			glog.Errorf("read configuration failed: %s", err.Error())
			return ErrInvalidConfig
		}
	}
	return
}

func reloadConfig() (err error) {
	glog.Info("load config")

	// try to load config from disk
	var configFile = viper.ConfigFileUsed()
	if configFile == "" {
		if glog.V(3) {
			glog.Error("no config file used")
		}
		return ErrInvalidConfig
	}

	if err = ReadConfig(configFile); err != nil {
		return ErrInvalidConfig
	}

	// print current config
	glog.Info(marshalConfigFile())

	// clear cache
	configMu.Lock()
	for k := range configCache {
		delete(configCache, k)
	}
	configMu.Unlock()

	var sid int
	if err = viper.UnmarshalKey("sid", &sid); err != nil {
		glog.Errorf("unmarshal option failed: %s", err.Error())
		return err
	}
	upstream.SetSelfID(sid)

	var option upstream.Option
	if err = viper.UnmarshalKey("upstream_option", &option); err != nil {
		glog.Errorf("unmarshal option failed: %s", err.Error())
		return err
	}

	if option.Resolv != nil {
		if err := option.Resolv.Normalize(); err != nil {
			glog.Errorf("invalid pattern for validates the domain name: %s", err.Error())
			return ErrInvalidConfig
		}
	}

	// update upstream
	var hosts []upstream.Host
	if err = viper.UnmarshalKey("hosts", &hosts); err != nil {
		glog.Errorf("unmarshal hosts failed: %s", err.Error())
		return err
	}

	if err = upstream.UpdateHosts(&option, hosts); err != nil {
		glog.Errorf("upstream update hosts failed: %s", err.Error())
		return err
	}

	if err = viper.UnmarshalKey("proxies", &hosts); err != nil {
		glog.Errorf("unmarshal proxies failed: %s", err.Error())
		return err
	}

	if err = upstream.UpdateProxyHosts(&option, hosts); err != nil {
		glog.Errorf("upstream update proxies failed: %s", err.Error())
		return err
	}

	// Truly update all the config state, should not error below.

	// set upstream option
	upstream.SetOption(&option)

	// update scp
	reuseBuffer := viper.GetInt("scp.reuse_buffer")
	if reuseBuffer > 0 {
		scp.ReuseBufferSize = reuseBuffer
	}
	handshakeTimeout := viper.GetInt("scp.handshake_timeout")
	if handshakeTimeout > 0 {
		scp.HandshakeTimeout = time.Duration(handshakeTimeout) * time.Second
	}
	return
}

func configItemBool(name string) bool {
	configMu.Lock()
	defer configMu.Unlock()
	if v, ok := configCache[name]; ok {
		return v.(bool)
	}
	v := viper.GetBool(name)
	configCache[name] = v
	return v
}

func configItemInt(name string) int {
	configMu.Lock()
	defer configMu.Unlock()
	if v, ok := configCache[name]; ok {
		return v.(int)
	}
	v := viper.GetInt(name)
	configCache[name] = v
	return v
}

func configItemTime(name string) time.Duration {
	seconds := configItemInt(name)
	if seconds <= 0 {
		return 0
	}
	return time.Duration(seconds) * time.Second
}
