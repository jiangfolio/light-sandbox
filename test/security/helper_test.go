//go:build linux

package security_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/jiangbyte/light-sandbox/pkg/sandbox"
)

func findSelfBinary(t *testing.T) string {
	t.Helper()
	if p := os.Getenv("LIGHT_SANDBOX_BIN"); p != "" {
		return p
	}
	candidates := []string{
		filepath.Join("..", "..", "bin", "light-sandbox"),
		filepath.Join("bin", "light-sandbox"),
	}
	for _, c := range candidates {
		if abs, err := filepath.Abs(c); err == nil {
			if st, err := os.Stat(abs); err == nil && !st.IsDir() {
				return abs
			}
		}
	}
	t.Fatal("未找到 bin/light-sandbox，请先 make build，或设置 LIGHT_SANDBOX_BIN")
	return ""
}

const (
	secWorkDir   = "/var/tmp/light-sandbox-sec"
	secFilesRoot = secWorkDir + "/files"
)

// stageFile 在 filesRoot 下创建唯一子目录并写入单个文件，返回相对 FilesRoot 的目录。
func stageFile(t *testing.T, filesRoot, name, content string) string {
	t.Helper()
	if err := os.MkdirAll(filesRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(filesRoot, "files-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	rel, err := filepath.Rel(filesRoot, dir)
	if err != nil {
		t.Fatal(err)
	}
	return rel
}

func newTestEngine(t *testing.T, seccomp bool) *sandbox.Engine {
	t.Helper()
	eng, err := sandbox.NewEngine(sandbox.EngineConfig{
		WorkDir:       secWorkDir,
		FilesRoot:     secFilesRoot,
		MaxConcurrent: 4,
		PoolSize:      2,
		Seccomp:       seccomp,
		RequireCgroup: true,
		SelfPath:      findSelfBinary(t),
		DefaultLimits: sandbox.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	h := eng.Health()
	if !h.Cgroup {
		t.Fatal("cgroup 不可用，安全测试不得静默跳过")
	}
	return eng
}

func runPython(t *testing.T, eng *sandbox.Engine, code string, lim sandbox.Limits) *sandbox.RunResult {
	t.Helper()
	res, err := eng.Run(t.Context(), &sandbox.RunRequest{
		FilesDir: stageFile(t, secFilesRoot, "main.py", code),
		Steps:    []sandbox.Step{{Command: []string{"python3", "-u", "main.py"}}},
		Limits:   lim,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	return res
}

// lastStep 取流水线最后一步；无则零值（统一 steps[] 契约）。
func lastStep(res *sandbox.RunResult) sandbox.StepResult {
	if res == nil {
		return sandbox.StepResult{Cases: []sandbox.ExecResult{}}
	}
	if s := res.LastStep(); s != nil {
		return *s
	}
	return sandbox.StepResult{Cases: []sandbox.ExecResult{}}
}

func lastStdout(res *sandbox.RunResult) string { return lastStep(res).Stdout }
func lastStderr(res *sandbox.RunResult) string { return lastStep(res).Stderr }
func lastTimeMs(res *sandbox.RunResult) int64  { return lastStep(res).TimeMs }
func lastWallMs(res *sandbox.RunResult) int64  { return lastStep(res).WallTimeMs }
func lastMemKb(res *sandbox.RunResult) int64   { return lastStep(res).MemoryKb }
func lastOOM(res *sandbox.RunResult) bool      { return lastStep(res).OOMKilled }

func baseLimits() sandbox.Limits {
	return sandbox.Limits{
		CPUMs: 1000, ClockMs: 3000, MemoryKb: 65536,
		StackKb: 8192, OutputKb: 256, Proc: 32, FileSizeKb: 8192,
	}
}

func requirePython(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("python3"); err != nil {
		t.Fatal("需要 python3")
	}
}
