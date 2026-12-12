//go:build linux

package integration_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jiangbyte/light-sandbox/pb"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// 本包 e2e 服务地址：TestMain 分配临时端口/workdir，避免与其它包并发抢 8888/cgroup。
var (
	httpBase       string
	grpcAddr       string
	natsURL        string
	sandboxWorkDir string // WorkDir：TestCaseRoot=workDir/cases，OutputRoot=workDir/outputs
	submitSubject  = "sandbox.e2e.submit"
	resultSubject  = "sandbox.e2e.result"
)

func pickFreePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port, nil
}

// startEmbeddedNATS 起一个带 JetStream 的嵌入式 NATS（独立 StoreDir）。
func startEmbeddedNATS(storeDir string) (string, func(), error) {
	port, err := pickFreePort()
	if err != nil {
		return "", nil, err
	}
	opts := &server.Options{JetStream: true, Host: "127.0.0.1", Port: port, StoreDir: storeDir}
	srv, err := server.NewServer(opts)
	if err != nil {
		return "", nil, err
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		return "", nil, fmt.Errorf("embedded nats not ready")
	}
	return fmt.Sprintf("nats://127.0.0.1:%d", port), srv.Shutdown, nil
}

// resetStreams 尽力删除 e2e 专属 stream，避免历史消息/残留状态干扰；失败不致命。
func resetStreams(url string) {
	nc, err := nats.Connect(url)
	if err != nil {
		return
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		return
	}
	for _, s := range []string{"E2E_SUBMIT", "E2E_RESULT"} {
		_ = js.DeleteStream(s)
	}
}

// startEmbeddedEtcd 起一个单节点嵌入式 etcd。
func startEmbeddedEtcd(dataDir string) (string, func(), error) {
	clientPort, err := pickFreePort()
	if err != nil {
		return "", nil, err
	}
	peerPort, err := pickFreePort()
	if err != nil {
		return "", nil, err
	}
	clientURL := fmt.Sprintf("http://127.0.0.1:%d", clientPort)
	peerURL := fmt.Sprintf("http://127.0.0.1:%d", peerPort)

	cfg := embed.NewConfig()
	cfg.Dir = dataDir
	cfg.LogLevel = "error"
	cu, err := url.Parse(clientURL)
	if err != nil {
		return "", nil, err
	}
	pu, err := url.Parse(peerURL)
	if err != nil {
		return "", nil, err
	}
	cfg.ListenClientUrls = []url.URL{*cu}
	cfg.AdvertiseClientUrls = []url.URL{*cu}
	cfg.ListenPeerUrls = []url.URL{*pu}
	cfg.AdvertisePeerUrls = []url.URL{*pu}
	cfg.InitialCluster = "default=" + peerURL

	e, err := embed.StartEtcd(cfg)
	if err != nil {
		return "", nil, err
	}
	select {
	case <-e.Server.ReadyNotify():
	case <-time.After(10 * time.Second):
		e.Close()
		return "", nil, fmt.Errorf("embedded etcd not ready")
	}
	return clientURL, e.Close, nil
}

func TestMain(m *testing.M) {
	bin := os.Getenv("LIGHT_SANDBOX_BIN")
	if bin == "" {
		bin = filepath.Join("..", "..", "bin", "light-sandbox")
		if abs, err := filepath.Abs(bin); err == nil {
			bin = abs
		}
	}

	httpPort, err := pickFreePort()
	if err != nil {
		fmt.Fprintf(os.Stderr, "http port: %v\n", err)
		os.Exit(1)
	}
	grpcPort, err := pickFreePort()
	if err != nil {
		fmt.Fprintf(os.Stderr, "grpc port: %v\n", err)
		os.Exit(1)
	}
	promPort, err := pickFreePort()
	if err != nil {
		fmt.Fprintf(os.Stderr, "prom port: %v\n", err)
		os.Exit(1)
	}
	rpcPromPort, err := pickFreePort()
	if err != nil {
		fmt.Fprintf(os.Stderr, "rpc prom port: %v\n", err)
		os.Exit(1)
	}
	workDir, err := os.MkdirTemp("", "light-sandbox-e2e-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "workdir: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = os.RemoveAll(workDir) }()

	// NATS / etcd：默认自包含起嵌入式实例；同时设置 E2E_NATS_URL + E2E_ETCD_ENDPOINT 时复用外部实例。
	natsEndpoint := os.Getenv("E2E_NATS_URL")
	etcdURL := os.Getenv("E2E_ETCD_ENDPOINT")
	if (natsEndpoint == "") != (etcdURL == "") {
		fmt.Fprintln(os.Stderr, "E2E_NATS_URL 与 E2E_ETCD_ENDPOINT 需同时设置")
		os.Exit(1)
	}
	stopNATS, stopEtcd := func() {}, func() {}
	if natsEndpoint == "" {
		natsEndpoint, stopNATS, err = startEmbeddedNATS(filepath.Join(workDir, "nats"))
		if err != nil {
			fmt.Fprintf(os.Stderr, "embedded nats: %v\n", err)
			os.Exit(1)
		}
		etcdURL, stopEtcd, err = startEmbeddedEtcd(filepath.Join(workDir, "etcd"))
		if err != nil {
			fmt.Fprintf(os.Stderr, "embedded etcd: %v\n", err)
			os.Exit(1)
		}
	} else {
		// 复用外部实例：先清掉同名 e2e stream，避免历史消息干扰
		resetStreams(natsEndpoint)
	}
	defer stopNATS()
	defer stopEtcd()

	// 外部 etcd 若开启鉴权，通过环境变量注入账号密码（留空表示无鉴权）。
	etcdAuth := ""
	if u := os.Getenv("E2E_ETCD_USER"); u != "" {
		etcdAuth = fmt.Sprintf("\n  Username: %q\n  Password: %q", u, os.Getenv("E2E_ETCD_PASS"))
	}

	cfg := fmt.Sprintf(`
Name: light-sandbox-e2e
Host: 127.0.0.1
Port: %d
Timeout: 30000
MaxBytes: 16777216
Http:
  Enabled: true
Grpc:
  Enabled: true
RpcServerConf:
  Name: light-sandbox-e2e.rpc
  ListenOn: 127.0.0.1:%d
  Timeout: 30000
  Prometheus:
    Host: 127.0.0.1
    Port: %d
    Path: /metrics
Prometheus:
  Host: 127.0.0.1
  Port: %d
  Path: /metrics
Sandbox:
  PoolSize: 4
  MaxConcurrent: 8
  WorkDir: %s
  Seccomp: true
  NetworkDefault: false
  RequireCgroup: true
  CompileCache:
    Enabled: true
    TTLSeconds: 604800
    MaxEntries: 256
EtcdRegistry:
  Endpoints: [%q]
  Prefix: /light-sandbox/e2e-nodes
  LeaseTTLSeconds: 10%s
Nats:
  Url: %q
  SubmitStream: E2E_SUBMIT
  ResultStream: E2E_RESULT
  SubmitSubject: sandbox.e2e.submit
  ResultSubject: sandbox.e2e.result
  Durable: e2e-workers
  Concurrency: 4
  AckWaitSeconds: 30
  MaxDeliver: 5
Log:
  ServiceName: light-sandbox-e2e
  Mode: console
  Level: error
`, httpPort, grpcPort, rpcPromPort, promPort, workDir, etcdURL, etcdAuth, natsEndpoint)

	cfgPath := filepath.Join(workDir, "sandbox.yaml")
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
		fmt.Fprintf(os.Stderr, "write cfg: %v\n", err)
		os.Exit(1)
	}

	httpBase = fmt.Sprintf("http://127.0.0.1:%d", httpPort)
	grpcAddr = fmt.Sprintf("127.0.0.1:%d", grpcPort)
	natsURL = natsEndpoint
	sandboxWorkDir = workDir

	cmd := exec.Command(bin, "-f", cfgPath)
	cmd.Env = os.Environ()
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "start server: %v\n", err)
		os.Exit(1)
	}
	deadline := time.Now().Add(15 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		resp, err := http.Get(httpBase + "/api/v1/health")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == 200 {
				ready = true
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !ready {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		fmt.Fprintf(os.Stderr, "server health timeout at %s\n", httpBase)
		os.Exit(1)
	}
	code := m.Run()
	_ = cmd.Process.Kill()
	_, _ = cmd.Process.Wait()
	// 复用外部 NATS 时清理本次创建的 stream，避免污染共享实例
	if os.Getenv("E2E_NATS_URL") != "" {
		resetStreams(natsEndpoint)
	}
	os.Exit(code)
}

func TestHTTPHealth(t *testing.T) {
	resp, err := http.Get(httpBase + "/api/v1/health")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(raw), `"ok":true`) {
		t.Fatalf("health: %s", raw)
	}
}

func TestGRPCHealth(t *testing.T) {
	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc dial: %v", err)
	}
	defer conn.Close()

	cli := pb.NewSandboxClient(conn)
	h, err := cli.Health(context.Background(), &pb.HealthRequest{})
	if err != nil {
		t.Fatalf("grpc health: %v", err)
	}
	if !h.Ok {
		t.Fatalf("health not ok: %+v", h)
	}
}
