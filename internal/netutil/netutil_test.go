package netutil

import (
	"net"
	"testing"
)

func TestAdvertiseAddr(t *testing.T) {
	cases := []struct {
		addr, detected, want string
	}{
		{"0.0.0.0:8888", "10.0.0.3", "10.0.0.3:8888"},
		{"[::]:8888", "10.0.0.3", "10.0.0.3:8888"},
		{":8888", "10.0.0.3", "10.0.0.3:8888"},
		{"127.0.0.1:8888", "10.0.0.3", "127.0.0.1:8888"},
		{"10.0.0.3:8888", "192.168.1.5", "10.0.0.3:8888"},
		{"0.0.0.0:8888", "", "0.0.0.0:8888"},
		{"", "10.0.0.3", ""},
		{"not-an-addr", "10.0.0.3", "not-an-addr"},
	}
	for _, c := range cases {
		if got := AdvertiseAddr(c.addr, c.detected); got != c.want {
			t.Errorf("AdvertiseAddr(%q,%q)=%q want %q", c.addr, c.detected, got, c.want)
		}
	}
}

func TestDetectIP(t *testing.T) {
	ip := DetectIP()
	if ip == "" {
		t.Fatal("DetectIP returned empty")
	}
	// 探测结果应能作为 host 使用（IP 或主机名）。
	if parsed := net.ParseIP(ip); parsed == nil {
		if _, err := net.LookupHost(ip); err != nil {
			t.Fatalf("DetectIP=%q 既非 IP 也无法解析为主机名", ip)
		}
	}
}
