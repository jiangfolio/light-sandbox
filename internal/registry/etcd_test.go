package registry

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jiangbyte/light-sandbox/internal/config"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
)

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func mustURLs(t *testing.T, s ...string) []url.URL {
	t.Helper()
	out := make([]url.URL, 0, len(s))
	for _, x := range s {
		u, err := url.Parse(x)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, *u)
	}
	return out
}

func startEtcd(t *testing.T) string {
	t.Helper()
	clientURL := fmt.Sprintf("http://127.0.0.1:%d", freePort(t))
	peerURL := fmt.Sprintf("http://127.0.0.1:%d", freePort(t))

	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	cfg.ListenClientUrls = mustURLs(t, clientURL)
	cfg.AdvertiseClientUrls = mustURLs(t, clientURL)
	cfg.ListenPeerUrls = mustURLs(t, peerURL)
	cfg.AdvertisePeerUrls = mustURLs(t, peerURL)
	cfg.InitialCluster = "default=" + peerURL

	e, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-e.Server.ReadyNotify():
	case <-time.After(10 * time.Second):
		e.Close()
		t.Fatal("etcd not ready")
	}
	t.Cleanup(e.Close)
	return clientURL
}

func TestRegistryRegister(t *testing.T) {
	clientURL := startEtcd(t)

	cfg := config.EtcdConf{
		Endpoints:       []string{clientURL},
		Prefix:          "/light-sandbox/nodes",
		LeaseTTLSeconds: 5,
		DialTimeoutMs:   5000,
	}
	r := New(cfg, NodeInfo{NodeID: "node-1", HTTPAddr: "127.0.0.1:8888"},
		func() (int64, int, bool) { return 3, 8, true })
	go r.Start()
	defer r.Stop()

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{clientURL}, DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	key := "/light-sandbox/nodes/node-1"
	var got NodeInfo
	found := false
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := cli.Get(ctx, key)
		cancel()
		if err == nil && resp.Count > 0 {
			if err := json.Unmarshal(resp.Kvs[0].Value, &got); err != nil {
				t.Fatal(err)
			}
			found = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !found {
		t.Fatal("node not registered in etcd")
	}
	if got.SchemaVersion != 1 || got.NodeID != "node-1" || got.Kernel != "linux" ||
		got.HTTPAddr != "127.0.0.1:8888" || got.InFlight != 3 ||
		got.MaxConcurrent != 8 || !got.Healthy {
		t.Fatalf("node info mismatch: %+v", got)
	}
}

func TestHelpers(t *testing.T) {
	id := newNodeID()
	if id == "" || !strings.Contains(id, "-") {
		t.Fatalf("bad node id: %q", id)
	}

	r := New(config.EtcdConf{Prefix: "/foo/"}, NodeInfo{NodeID: "n1"}, nil)
	if r.key() != "/foo/n1" {
		t.Fatalf("key=%s", r.key())
	}
	if r.static.Kernel != "linux" || r.static.StartedAt == "" {
		t.Fatalf("static defaults not filled: %+v", r.static)
	}
	if r.static.Capabilities == nil {
		t.Fatal("capabilities not detected")
	}
}
