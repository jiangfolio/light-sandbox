//go:build linux

package integration_test

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jiangbyte/light-sandbox/pb"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
)

// natsConn 返回测试用 NATS 连接与 JetStream 上下文。
func natsConn(t *testing.T) (*nats.Conn, nats.JetStreamContext) {
	t.Helper()
	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := nc.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	return nc, js
}

// addSrc 读两个整数求和；printfSrc 无输入直接打印 42。
const (
	addSrc    = "#include <stdio.h>\nint main(){int a,b;if(scanf(\"%d %d\",&a,&b)!=2)return 1;printf(\"%d\\n\",a+b);return 0;}\n"
	printfSrc = "#include <stdio.h>\nint main(){printf(\"42\\n\");return 0;}\n"
)

// uniqueID 生成测试内唯一的目录后缀，避免不同用例互相覆盖暂存目录。
func uniqueID(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

// stageSource 把 main.c 写入 FilesRoot/<id>，返回相对 FilesRoot 的 files_dir。
func stageSource(t *testing.T, id, content string) string {
	t.Helper()
	dir := filepath.Join(sandboxWorkDir, "files", id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.c"), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return id
}

// stageCases 把若干 .in 写入 TestCaseRoot/<id>，返回相对 TestCaseRoot 的 test_case_dir。
func stageCases(t *testing.T, id string, inputs []string) string {
	t.Helper()
	dir := filepath.Join(sandboxWorkDir, "cases", id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for i, in := range inputs {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%d.in", i+1)), []byte(in), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return id
}

// taskRequest 构造一个 C 编译+运行任务（源码从 files_dir 复制）。
func taskRequest(filesDir string) *pb.RunRequest {
	return &pb.RunRequest{
		Language: "c",
		FilesDir: filesDir,
		Steps: []*pb.Step{
			{Name: "compile", Command: []string{"gcc", "-O2", "main.c", "-o", "main"}},
			{Name: "run", Command: []string{"./main"}},
		},
		Artifacts: []string{"main"},
		Limits: &pb.Limits{
			CpuMs: 10000, ClockMs: 20000, MemoryKb: 262144,
			OutputKb: 1024, Proc: 64, FileSizeKb: 49152,
		},
	}
}

// publish 发布 TaskSubmit，返回 task_id。
func publish(t *testing.T, js nats.JetStreamContext, submit *pb.TaskSubmit) string {
	t.Helper()
	if submit.TaskId == "" {
		submit.TaskId = fmt.Sprintf("e2e-%d", time.Now().UnixNano())
	}
	data, err := proto.Marshal(submit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.Publish(submitSubject, data); err != nil {
		t.Fatalf("publish: %v", err)
	}
	return submit.TaskId
}

// collect 订阅结果，直到收齐 ids 或超时；忽略无关结果。
func collect(t *testing.T, nc *nats.Conn, ids map[string]bool, timeout time.Duration) map[string]*pb.TaskResult {
	t.Helper()
	sub, err := nc.SubscribeSync(resultSubject)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Unsubscribe() }()

	out := make(map[string]*pb.TaskResult, len(ids))
	deadline := time.Now().Add(timeout)
	for len(out) < len(ids) {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("等待结果超时，已收 %d/%d", len(out), len(ids))
		}
		msg, err := sub.NextMsg(remaining)
		if err != nil {
			t.Fatalf("next msg: %v（已收 %d/%d）", err, len(out), len(ids))
		}
		var res pb.TaskResult
		if err := proto.Unmarshal(msg.Data, &res); err != nil {
			t.Fatalf("decode TaskResult: %v", err)
		}
		if ids[res.TaskId] {
			out[res.TaskId] = &res
		}
	}
	return out
}

func lastStep(r *pb.RunResponse) *pb.StepResult {
	if r == nil || len(r.Steps) == 0 {
		return nil
	}
	return r.Steps[len(r.Steps)-1]
}

func TestTaskRun(t *testing.T) {
	nc, js := natsConn(t)

	// 无 test_case_dir：单次空输入运行，stdout 内联回传
	sub := &pb.TaskSubmit{Request: taskRequest(stageSource(t, uniqueID("run"), printfSrc))}
	id := publish(t, js, sub)
	res := collect(t, nc, map[string]bool{id: true}, 30*time.Second)[id]

	if res.State != "done" {
		t.Fatalf("state=%s error=%s", res.State, res.Error)
	}
	if res.Result == nil || res.Result.Status != "Accepted" {
		t.Fatalf("result=%+v", res.Result)
	}
	last := lastStep(res.Result)
	if last == nil || last.Status != "Accepted" || !strings.Contains(last.Stdout, "42") {
		t.Fatalf("last step=%+v", last)
	}
	t.Logf("run ok: compile cached=%v, stdout=%q", res.Result.Steps[0].Cached, last.Stdout)
}

func TestTaskCompileError(t *testing.T) {
	nc, js := natsConn(t)

	req := taskRequest(stageSource(t, uniqueID("bad"), "int main(){ this is not c }\n"))
	id := publish(t, js, &pb.TaskSubmit{Request: req})
	res := collect(t, nc, map[string]bool{id: true}, 30*time.Second)[id]

	if res.State != "done" || res.Result == nil {
		t.Fatalf("state=%s result=%+v", res.State, res.Result)
	}
	if res.Result.Status != "NonZeroExit" {
		t.Fatalf("status=%s steps=%+v", res.Result.Status, res.Result.Steps)
	}
	if len(res.Result.Steps) != 1 || res.Result.Steps[0].Message != "编译失败" {
		t.Fatalf("steps=%+v", res.Result.Steps)
	}
}

func TestTaskMultiCase(t *testing.T) {
	nc, js := natsConn(t)

	// 源码落 FilesRoot，测点落 TestCaseRoot（workDir 下默认根）
	inputs := []string{"1 2\n", "40 2\n", "100 200\n"}
	req := taskRequest(stageSource(t, uniqueID("multi"), addSrc))
	req.TestCaseDir = stageCases(t, uniqueID("multi-cases"), inputs)
	req.StopOnFail = false
	id := publish(t, js, &pb.TaskSubmit{Request: req})
	res := collect(t, nc, map[string]bool{id: true}, 30*time.Second)[id]

	if res.State != "done" || res.Result == nil {
		t.Fatalf("state=%s result=%+v", res.State, res.Result)
	}
	r := res.Result
	if r.Status != "Accepted" || int(r.CaseCount) != len(inputs) || int(r.CaseFinished) != len(inputs) {
		t.Fatalf("status=%s case_count=%d finished=%d", r.Status, r.CaseCount, r.CaseFinished)
	}
	if r.OutputDir == "" || r.CasesFile == "" {
		t.Fatalf("output_dir=%q cases_file=%q", r.OutputDir, r.CasesFile)
	}

	// 明细落 OutputRoot（workDir/outputs/<output_dir>/cases.jsonl）
	casesFile := filepath.Join(sandboxWorkDir, "outputs", r.CasesFile)
	f, err := os.Open(casesFile)
	if err != nil {
		t.Fatalf("open cases file: %v", err)
	}
	defer f.Close()
	lines := 0
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) != "" {
			lines++
		}
	}
	if lines != len(inputs) {
		t.Fatalf("cases.jsonl lines=%d want %d", lines, len(inputs))
	}
	t.Logf("multi-case ok: %d cases, output_dir=%s", lines, r.OutputDir)
}

func TestTaskConcurrent(t *testing.T) {
	nc, js := natsConn(t)

	const n = 6
	ids := make(map[string]bool, n)
	req := taskRequest(stageSource(t, uniqueID("conc"), printfSrc))
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("conc-%d-%d", time.Now().UnixNano(), i)
		ids[id] = true
		publish(t, js, &pb.TaskSubmit{TaskId: id, Request: req})
	}
	results := collect(t, nc, ids, 60*time.Second)
	for id, res := range results {
		if res.State != "done" || res.Result == nil || res.Result.Status != "Accepted" {
			t.Fatalf("task %s state=%s result=%+v", id, res.State, res.Result)
		}
		if last := lastStep(res.Result); last == nil || !strings.Contains(last.Stdout, "42") {
			t.Fatalf("task %s last=%+v", id, last)
		}
	}
	t.Logf("concurrency ok: %d tasks", len(results))
}

// TestTaskBadMessage 验证 worker 丢弃坏消息后仍能继续处理正常任务。
func TestTaskBadMessage(t *testing.T) {
	nc, js := natsConn(t)

	if _, err := js.Publish(submitSubject, []byte("not-a-protobuf")); err != nil {
		t.Fatalf("publish garbage: %v", err)
	}

	id := publish(t, js, &pb.TaskSubmit{Request: taskRequest(stageSource(t, uniqueID("badmsg"), printfSrc))})
	res := collect(t, nc, map[string]bool{id: true}, 30*time.Second)[id]
	if res.State != "done" || res.Result == nil || res.Result.Status != "Accepted" {
		t.Fatalf("state=%s result=%+v", res.State, res.Result)
	}
}
