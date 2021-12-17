package main

import (
	"bufio"
	"fmt"
	"io"
	"io/ioutil"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/xjdrew/glog"
)

type sysMetrics struct {
	metrics  map[string]*prometheus.Desc
	mutex    sync.Mutex
	cpustart int64
	rd       bufio.Reader
}

func newSysMetrics() *sysMetrics {
	return &sysMetrics{
		cpustart: 0,
		rd:       *bufio.NewReader(os.Stderr),
		metrics: map[string]*prometheus.Desc{
			"cpu":      prometheus.NewDesc("go_sys_cpu_total", "cpu", nil, nil),
			"rbytes":   prometheus.NewDesc("go_sys_net_rbytes", "rbytes", []string{"face"}, nil),
			"rpackets": prometheus.NewDesc("go_sys_net_rpackets", "rpackets", []string{"face"}, nil),
			"rerrs":    prometheus.NewDesc("go_sys_net_rerrs", "rerrs", []string{"face"}, nil),
			"rdrop":    prometheus.NewDesc("go_sys_net_rdrop", "rdrop", []string{"face"}, nil),
			"tbytes":   prometheus.NewDesc("go_sys_net_tbytes", "tbytes", []string{"face"}, nil),
			"tpackets": prometheus.NewDesc("go_sys_net_tpackets", "tpackets", []string{"face"}, nil),
			"terrs":    prometheus.NewDesc("go_sys_net_terrs", "terrs", []string{"face"}, nil),
			"tdrop":    prometheus.NewDesc("go_sys_net_tdrop", "tdrop", []string{"face"}, nil),
		},
	}
}

func readAll(file string) (ret string, err error) {
	var f *os.File
	if f, err = os.Open(file); err != nil {
		return
	}
	defer f.Close()
	var content []byte
	if content, err = ioutil.ReadAll(f); err != nil {
		return
	}
	ret = string(content)
	return ret, nil
}

func toInt64(l string) (int64, error) {
	r, err := strconv.ParseInt(l, 10, 64)
	if err != nil {
		return 0, err
	}
	return r, nil
}

func toFloat64(l string) float64 {
	r, err := strconv.ParseFloat(l, 64)
	if err != nil {
		return 0
	}
	return r
}

func (c *sysMetrics) cpuCollect(ch chan<- prometheus.Metric) (err error) {
	var content string
	if content, err = readAll(fmt.Sprintf("/proc/%d/stat", os.Getpid())); err != nil {
		return
	}
	var ti, all int64
	cols := strings.Split(content, " ")
	all = 0
	if ti, err = toInt64(cols[13]); err != nil { // utime
		return
	}
	all += ti
	if ti, err = toInt64(cols[14]); err != nil { // stime
		return
	}
	all += ti
	if ti, err = toInt64(cols[15]); err != nil { // cutime
		return
	}
	all += ti
	if ti, err = toInt64(cols[17]); err != nil { // cstime
		return
	}
	all += ti
	if c.cpustart == 0 {
		c.cpustart = all
	}
	r := all - c.cpustart
	ch <- prometheus.MustNewConstMetric(c.metrics["cpu"], prometheus.GaugeValue, float64(r))
	return nil
}

func querySlice(cols []string, start, count int) (string, int) {
	for i := start; i < len(cols); i++ {
		if cols[i] != "" {
			if count == 0 {
				return cols[i], i + 1
			}
			count--
		}
	}
	return "", len(cols)
}

func (c *sysMetrics) netCollect(ch chan<- prometheus.Metric) (err error) {
	var f *os.File
	if f, err = os.Open(fmt.Sprintf("/proc/%d/net/dev", os.Getpid())); err != nil {
		return
	}
	defer f.Close()
	r := c.rd
	r.Reset(f)

	if _, err = r.ReadString('\n'); err != nil {
		return
	}
	if _, err = r.ReadString('\n'); err != nil {
		return
	}

	for {
		var line string
		if line, err = r.ReadString('\n'); err != nil {
			if err == io.EOF {
				err = nil
			}
			return
		}
		cols := strings.Split(line, ":")
		face := strings.TrimSpace(cols[0])
		cls := strings.Split(cols[1], " ")
		pos := 0
		var key string
		key, pos = querySlice(cls, pos, 0)
		ch <- prometheus.MustNewConstMetric(c.metrics["rbytes"], prometheus.CounterValue, toFloat64(key), face)
		key, pos = querySlice(cls, pos, 0)
		ch <- prometheus.MustNewConstMetric(c.metrics["rpackets"], prometheus.CounterValue, toFloat64(key), face) //1
		key, pos = querySlice(cls, pos, 0)
		ch <- prometheus.MustNewConstMetric(c.metrics["rerrs"], prometheus.CounterValue, toFloat64(key), face) //2
		key, pos = querySlice(cls, pos, 0)
		ch <- prometheus.MustNewConstMetric(c.metrics["rdrop"], prometheus.CounterValue, toFloat64(key), face) //3

		key, pos = querySlice(cls, pos, 4)
		ch <- prometheus.MustNewConstMetric(c.metrics["tbytes"], prometheus.CounterValue, toFloat64(key), face) //8
		key, pos = querySlice(cls, pos, 0)
		ch <- prometheus.MustNewConstMetric(c.metrics["tpackets"], prometheus.CounterValue, toFloat64(key), face) //9
		key, pos = querySlice(cls, pos, 0)
		ch <- prometheus.MustNewConstMetric(c.metrics["terrs"], prometheus.CounterValue, toFloat64(key), face) //10
		key, _ = querySlice(cls, pos, 0)
		ch <- prometheus.MustNewConstMetric(c.metrics["tdrop"], prometheus.CounterValue, toFloat64(key), face) //11
	}
}

func (c *sysMetrics) Describe(ch chan<- *prometheus.Desc) {
	for _, m := range c.metrics {
		ch <- m
	}
}

func (c *sysMetrics) Collect(ch chan<- prometheus.Metric) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if err := c.cpuCollect(ch); err != nil {
		glog.Errorf("cpuCollect=%s", err.Error())
	}
	if err := c.netCollect(ch); err != nil {
		glog.Errorf("netCollect=%s", err.Error())
	}
}

func init() {
	prometheus.MustRegister(newSysMetrics())
}
