package registry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/jiangbyte/light-sandbox/internal/config"
	"github.com/zeromicro/go-zero/core/logx"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// NodeInfo 注册到 etcd 的节点信息（schema_version 便于演进）。
type NodeInfo struct {
	SchemaVersion int      `json:"schema_version"`
	NodeID        string   `json:"node_id"`
	Kernel        string   `json:"kernel"`
	HTTPAddr      string   `json:"http_addr,omitempty"`
	GRPCAddr      string   `json:"grpc_addr,omitempty"`
	Capabilities  []string `json:"capabilities,omitempty"`
	InFlight      int64    `json:"in_flight"`
	MaxConcurrent int      `json:"max_concurrent"`
	Healthy       bool     `json:"healthy"`
	StartedAt     string   `json:"started_at"`
}

// Snapshot 返回节点的动态负载与健康状态。
type Snapshot func() (inFlight int64, maxConcurrent int, healthy bool)

// Registry 通过 etcd lease 注册节点，供平台发现；关闭时 revoke。
type Registry struct {
	cfg      config.EtcdConf
	static   NodeInfo
	snapshot Snapshot

	client  *clientv3.Client
	leaseID clientv3.LeaseID
	cancel  context.CancelFunc
}

// New 构造注册器；static 提供静态字段，snapshot 提供每周期刷新的负载字段。
func New(cfg config.EtcdConf, static NodeInfo, snapshot Snapshot) *Registry {
	static.SchemaVersion = 1
	if static.Kernel == "" {
		static.Kernel = "linux"
	}
	if static.NodeID == "" {
		static.NodeID = newNodeID()
	}
	if static.StartedAt == "" {
		static.StartedAt = time.Now().UTC().Format(time.RFC3339)
	}
	if static.Capabilities == nil {
		static.Capabilities = detectCapabilities()
	}
	return &Registry{cfg: cfg, static: static, snapshot: snapshot}
}

// newClient 建立 etcd 客户端；Username 非空时带鉴权。
func (r *Registry) newClient() (*clientv3.Client, error) {
	cfg := clientv3.Config{
		Endpoints:   r.cfg.Endpoints,
		DialTimeout: time.Duration(r.cfg.DialTimeoutMs) * time.Millisecond,
	}
	if r.cfg.Username != "" {
		cfg.Username = r.cfg.Username
		cfg.Password = r.cfg.Password
	}
	return clientv3.New(cfg)
}

func (r *Registry) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel

	cli, err := r.newClient()
	if err != nil {
		logx.Errorf("etcd connect: %v", err)
		return
	}
	r.client = cli

	ttl := int64(r.cfg.LeaseTTLSeconds)
	if ttl <= 0 {
		ttl = 15
	}
	lease, err := cli.Grant(ctx, ttl)
	if err != nil {
		logx.Errorf("etcd grant lease: %v", err)
		_ = cli.Close()
		return
	}
	r.leaseID = lease.ID

	ka, err := cli.KeepAlive(ctx, lease.ID)
	if err != nil {
		logx.Errorf("etcd keepalive: %v", err)
		_, _ = cli.Revoke(ctx, lease.ID)
		_ = cli.Close()
		return
	}

	r.put(ctx)

	refresh := max(time.Duration(ttl)*time.Second/3, time.Second)
	ticker := time.NewTicker(refresh)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.revoke()
			_ = cli.Close()
			return
		case _, ok := <-ka:
			if !ok {
				// 连接失效，key 随 lease 过期自动移除；尝试重连。
				logx.Error("etcd keepalive 中断，尝试重连")
				cli2, rerr := r.newClient()
				if rerr != nil {
					time.Sleep(time.Second)
					continue
				}
				_ = cli.Close()
				cli = cli2
				r.client = cli
				lease2, gerr := cli.Grant(ctx, ttl)
				if gerr != nil {
					logx.Errorf("etcd re-grant: %v", gerr)
					time.Sleep(time.Second)
					continue
				}
				r.leaseID = lease2.ID
				ka2, kerr := cli.KeepAlive(ctx, lease2.ID)
				if kerr != nil {
					logx.Errorf("etcd re-keepalive: %v", kerr)
					time.Sleep(time.Second)
					continue
				}
				ka = ka2
				r.put(ctx)
			}
		case <-ticker.C:
			r.put(ctx)
		}
	}
}

func (r *Registry) Stop() {
	if r.cancel != nil {
		r.cancel()
	}
}

func (r *Registry) key() string {
	return strings.TrimRight(r.cfg.Prefix, "/") + "/" + r.static.NodeID
}

func (r *Registry) put(ctx context.Context) {
	info := r.static
	if r.snapshot != nil {
		info.InFlight, info.MaxConcurrent, info.Healthy = r.snapshot()
	}
	data, err := json.Marshal(info)
	if err != nil {
		logx.Errorf("etcd marshal node info: %v", err)
		return
	}
	putCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if _, err := r.client.Put(putCtx, r.key(), string(data), clientv3.WithLease(r.leaseID)); err != nil {
		logx.Errorf("etcd put %s: %v", r.key(), err)
	}
}

func (r *Registry) revoke() {
	if r.client == nil || r.leaseID == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _ = r.client.Revoke(ctx, r.leaseID)
}

func newNodeID() string {
	host, _ := os.Hostname()
	buf := make([]byte, 4)
	_, _ = rand.Read(buf)
	return strings.TrimSpace(host) + "-" + hex.EncodeToString(buf)
}

func detectCapabilities() []string {
	out := make([]string, 0, 3)
	for _, tool := range []string{"gcc", "g++", "go"} {
		if _, err := exec.LookPath(tool); err == nil {
			out = append(out, tool)
		}
	}
	return out
}
