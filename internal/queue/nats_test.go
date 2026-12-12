package queue

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/jiangbyte/light-sandbox/internal/config"
	"github.com/jiangbyte/light-sandbox/pb"
	"github.com/jiangbyte/light-sandbox/pkg/sandbox"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
)

type fakeExec struct {
	result *sandbox.RunResult
	err    error
}

func (f fakeExec) Run(_ context.Context, _ *sandbox.RunRequest) (*sandbox.RunResult, error) {
	return f.result, f.err
}

func (f fakeExec) Health() sandbox.HealthInfo { return sandbox.HealthInfo{OK: true} }

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// startNATS 起一个带 JetStream 的嵌入式 NATS，返回 client URL。
func startNATS(t *testing.T) string {
	t.Helper()
	port := freePort(t)
	// 每个测试独立 StoreDir，避免 JetStream 落盘状态在测试之间/多次运行间串扰。
	opts := &server.Options{JetStream: true, Host: "127.0.0.1", Port: port, StoreDir: t.TempDir()}
	srv, err := server.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats server not ready")
	}
	t.Cleanup(srv.Shutdown)
	return fmt.Sprintf("nats://127.0.0.1:%d", port)
}

// testCfg 用唯一后缀隔离各测试的 stream/subject/durable，避免串扰。
func testCfg(name string) config.NatsConf {
	return config.NatsConf{
		SubmitStream:   "SUB_" + name,
		ResultStream:   "RES_" + name,
		SubmitSubject:  "submit." + name,
		ResultSubject:  "result." + name,
		Durable:        "workers-" + name,
		Concurrency:    2,
		AckWaitSeconds: 30,
		MaxDeliver:     5,
	}
}

func waitStream(t *testing.T, js nats.JetStreamContext, name string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := js.StreamInfo(name); err == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("stream %s not created", name)
}

// TestEnsureConsumerReconcile 覆盖「重启后并发变更、旧 durable 消费者 MaxAckPending 不一致」的场景。
func TestEnsureConsumerReconcile(t *testing.T) {
	url := startNATS(t)
	cfg := testCfg("reconcile")
	cfg.Url = url

	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}

	w := New(cfg, fakeExec{})
	w.js = js
	if err := w.ensureStreams(); err != nil {
		t.Fatal(err)
	}
	waitStream(t, js, cfg.SubmitStream)

	// 先造一个 MaxAckPending=2 的旧 durable 消费者。
	if _, err := js.AddConsumer(cfg.SubmitStream, &nats.ConsumerConfig{
		Durable:        cfg.Durable,
		DeliverSubject: nats.NewInbox(),
		DeliverGroup:   cfg.Durable,
		AckPolicy:      nats.AckExplicitPolicy,
		FilterSubject:  cfg.SubmitSubject,
		MaxAckPending:  2,
		AckWait:        5 * time.Second,
	}); err != nil {
		t.Fatal(err)
	}

	// 以并发 5 对账，应把 MaxAckPending 同步为 5 而非报冲突。
	if err := w.ensureConsumer(5); err != nil {
		t.Fatalf("ensureConsumer: %v", err)
	}
	info, err := js.ConsumerInfo(cfg.SubmitStream, cfg.Durable)
	if err != nil {
		t.Fatal(err)
	}
	if info.Config.MaxAckPending != 5 {
		t.Fatalf("max ack pending=%d, want 5", info.Config.MaxAckPending)
	}
	if info.Config.DeliverSubject == "" {
		t.Fatal("deliver subject should be preserved")
	}

	// 不存在消费者时应无操作、不报错。
	w2 := New(testCfg("reconcile-none"), fakeExec{})
	w2.js = js
	if err := w2.ensureStreams(); err != nil {
		t.Fatal(err)
	}
	if err := w2.ensureConsumer(3); err != nil {
		t.Fatalf("ensureConsumer on missing consumer: %v", err)
	}
}

func TestWorkerSubmitResult(t *testing.T) {
	url := startNATS(t)
	cfg := testCfg("submitresult")
	cfg.Url = url

	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	exec := fakeExec{result: &sandbox.RunResult{
		Status:  sandbox.StatusAccepted,
		Message: "ok",
		Steps: []sandbox.StepResult{{
			Index:  1,
			Name:   "run",
			Status: sandbox.StatusAccepted,
			Cases:  []sandbox.ExecResult{},
		}},
	}}

	w := New(cfg, exec)
	go w.Start()
	defer w.Stop()

	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	waitStream(t, js, cfg.SubmitStream)

	resSub, err := nc.SubscribeSync(cfg.ResultSubject)
	if err != nil {
		t.Fatal(err)
	}
	defer resSub.Unsubscribe()

	// task_id 留空：节点应生成并在结果回传。
	submit := &pb.TaskSubmit{Request: &pb.RunRequest{Language: "c", FilesDir: "task-1"}}
	data, _ := proto.Marshal(submit)
	if _, err := js.Publish(cfg.SubmitSubject, data); err != nil {
		t.Fatal(err)
	}

	msg, err := resSub.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var tr pb.TaskResult
	if err := proto.Unmarshal(msg.Data, &tr); err != nil {
		t.Fatal(err)
	}
	if tr.State != "done" {
		t.Fatalf("state=%s error=%s", tr.State, tr.Error)
	}
	if tr.TaskId == "" {
		t.Fatal("empty task id")
	}
	if tr.Result == nil || tr.Result.Status != "Accepted" {
		t.Fatalf("result=%+v", tr.Result)
	}
}

func TestWorkerExecutorError(t *testing.T) {
	url := startNATS(t)
	cfg := testCfg("execerror")
	cfg.Url = url

	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	w := New(cfg, fakeExec{err: errors.New("boom")})
	go w.Start()
	defer w.Stop()

	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	waitStream(t, js, cfg.SubmitStream)

	resSub, err := nc.SubscribeSync(cfg.ResultSubject)
	if err != nil {
		t.Fatal(err)
	}
	defer resSub.Unsubscribe()

	submit := &pb.TaskSubmit{TaskId: "task-123", Request: &pb.RunRequest{Language: "c"}}
	data, _ := proto.Marshal(submit)
	if _, err := js.Publish(cfg.SubmitSubject, data); err != nil {
		t.Fatal(err)
	}

	msg, err := resSub.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var tr pb.TaskResult
	if err := proto.Unmarshal(msg.Data, &tr); err != nil {
		t.Fatal(err)
	}
	if tr.TaskId != "task-123" {
		t.Fatalf("task id=%s", tr.TaskId)
	}
	if tr.State != "failed" || tr.Error != "boom" {
		t.Fatalf("state=%s error=%s", tr.State, tr.Error)
	}
}
