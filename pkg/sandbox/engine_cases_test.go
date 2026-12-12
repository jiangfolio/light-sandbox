package sandbox

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDiscoverCaseDirNumeric(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"10.in", "2.in", "1.in", "a.in"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := discoverCaseDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"1", "2", "10", "a"}
	if len(got) != len(want) {
		t.Fatalf("len=%d want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i].ID != want[i] || got[i].StdinPath == "" {
			t.Fatalf("[%d]=%+v want id=%s", i, got[i], want[i])
		}
	}
}

func TestDiscoverCaseDirInfoJSON(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "x.in"), []byte("1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "y.in"), []byte("2"), 0o644); err != nil {
		t.Fatal(err)
	}
	info := `{"cases":[{"id":"y","input":"y.in"},{"id":"x","input":"x.in"}]}`
	if err := os.WriteFile(filepath.Join(dir, "info.json"), []byte(info), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := discoverCaseDir(dir)
	if err != nil || len(got) != 2 || got[0].ID != "y" || got[1].ID != "x" {
		t.Fatalf("got=%+v err=%v", got, err)
	}
}

func TestDiscoverCaseDirTraversalRejected(t *testing.T) {
	dir := t.TempDir()
	info := `{"cases":[{"id":"1","input":"../escape.in"}]}`
	if err := os.WriteFile(filepath.Join(dir, "info.json"), []byte(info), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := discoverCaseDir(dir); err == nil {
		t.Fatal("应拒绝路径穿越")
	}
}

func TestResolveCasesMaxLimit(t *testing.T) {
	root := t.TempDir()
	pack := filepath.Join(root, "p")
	if err := os.MkdirAll(pack, 0o755); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		name := filepath.Join(pack, string(rune('0'+i))+".in")
		// 用明确文件名
		_ = name
	}
	if err := os.WriteFile(filepath.Join(pack, "1.in"), []byte("a"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pack, "2.in"), []byte("b"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pack, "3.in"), []byte("c"), 0o644); err != nil {
		t.Fatal(err)
	}
	e := &Engine{cfg: EngineConfig{TestCaseRoot: root, MaxTestCases: 2}}
	_, err := e.resolveCases(&RunRequest{TestCaseDir: "p"})
	if err == nil {
		t.Fatal("应拒绝超过 MaxTestCases")
	}
	e.cfg.MaxTestCases = 10
	got, err := e.resolveCases(&RunRequest{TestCaseDir: "p"})
	if err != nil || len(got) != 3 {
		t.Fatalf("got=%+v err=%v", got, err)
	}
	got, err = e.resolveCases(&RunRequest{})
	if err != nil || len(got) != 1 || got[0].ID != "1" || got[0].StdinPath != "" {
		t.Fatalf("空输入单跑: %+v err=%v", got, err)
	}
}

func TestAggregateRunStep(t *testing.T) {
	all := aggregateRunStep(1, "run", []ExecResult{
		{ID: "1", Status: StatusAccepted, TimeMs: 10, WallTimeMs: 5, MemoryKb: 100, Stdout: "a"},
		{ID: "2", Status: StatusAccepted, TimeMs: 30, WallTimeMs: 7, MemoryKb: 80, Stdout: "b"},
	}, false)
	if all.Status != StatusAccepted || all.TimeMs != 30 || all.MemoryKb != 100 || all.WallTimeMs != 12 {
		t.Fatalf("agg ok: %+v", all)
	}
	if len(all.Cases) != 2 || all.Message != "" || all.Cases == nil {
		t.Fatalf("cases 应完整且无判题 message: %+v", all)
	}
	multi := aggregateRunStep(1, "run", []ExecResult{
		{ID: "1", Status: StatusAccepted, TimeMs: 1, WallTimeMs: 1},
		{ID: "2", Status: StatusTLE, TimeMs: 9, WallTimeMs: 2, Message: "超时"},
	}, true)
	if multi.Status != StatusTLE || multi.Message != "超时" || len(multi.Cases) != 0 || multi.Stdout != "" {
		t.Fatalf("multi file agg: %+v", multi)
	}
	single := aggregateRunStep(0, "run", []ExecResult{
		{ID: "1", Status: StatusAccepted, TimeMs: 3, Stdout: "x"},
	}, false)
	if len(single.Cases) != 1 || single.Stdout != "x" || single.Cases[0].Stdout != "x" {
		t.Fatalf("single: %+v", single)
	}
}

func TestCachedStepResultShape(t *testing.T) {
	s := cachedStepResult(0, "compile")
	if !s.Cached || s.Status != StatusAccepted || s.Cases == nil || len(s.Cases) != 0 {
		t.Fatalf("cached shape: %+v", s)
	}
}

func TestSanitizeCaseFileID(t *testing.T) {
	if got := sanitizeCaseFileID("../x"); got != ".._x" {
		t.Fatalf("got %q", got)
	}
	if sanitizeCaseFileID("") != "case" {
		t.Fatal("空 id")
	}
}
