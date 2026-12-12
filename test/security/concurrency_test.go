//go:build linux

package security_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/jiangbyte/light-sandbox/pkg/sandbox"
)

const busyFilesRoot = "/var/tmp/light-sandbox-sec-busy/files"

func TestMaxConcurrentBusy(t *testing.T) {
	requirePython(t)
	eng, err := sandbox.NewEngine(sandbox.EngineConfig{
		WorkDir:       "/var/tmp/light-sandbox-sec-busy",
		FilesRoot:     busyFilesRoot,
		MaxConcurrent: 1,
		Seccomp:       true,
		RequireCgroup: true,
		SelfPath:      findSelfBinary(t),
		DefaultLimits: sandbox.DefaultLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}

	lim := baseLimits()
	lim.ClockMs = 3000
	// 文件暂存在测试主协程完成，避免在 goroutine 中调用 t.Fatal/Cleanup
	holdDir := stageFile(t, busyFilesRoot, "main.py", "import time\ntime.sleep(1.5)\n")
	quickDir := stageFile(t, busyFilesRoot, "main.py", "print(1)\n")
	started := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		close(started)
		_, _ = eng.Run(context.Background(), &sandbox.RunRequest{
			FilesDir: holdDir,
			Steps:    []sandbox.Step{{Command: []string{"python3", "-u", "main.py"}}},
			Limits:   lim,
		})
	}()
	<-started
	// 稍等确保占住槽位
	res, err := eng.Run(context.Background(), &sandbox.RunRequest{
		FilesDir: quickDir,
		Steps:    []sandbox.Step{{Command: []string{"python3", "-u", "main.py"}}},
		Limits:   lim,
	})
	if err == nil {
		t.Fatalf("期望繁忙错误，却成功 status=%v", res)
	}
	if err != sandbox.ErrBusy {
		t.Fatalf("期望 ErrBusy，得到 %v", err)
	}
	wg.Wait()
}

func TestWorkdirCleanup(t *testing.T) {
	requirePython(t)
	eng := newTestEngine(t, true)
	lim := baseLimits()
	lim.MemoryKb = 131072
	lim.Proc = 64
	first := runPython(t, eng, "open('leftover.txt','w').write('x')\nprint('wrote')\n", lim)
	if first.Status != sandbox.StatusAccepted {
		t.Fatalf("准备文件失败 status=%s err=%q msg=%q", first.Status, lastStderr(first), first.Message)
	}
	res := runPython(t, eng, "import os\nprint('exists', os.path.exists('leftover.txt'))\n", lim)
	if res.Status != sandbox.StatusAccepted {
		t.Fatalf("status=%s stderr=%q msg=%q", res.Status, lastStderr(res), res.Message)
	}
	if !strings.Contains(lastStdout(res), "exists False") {
		t.Fatalf("workdir 应被清理，得到 %q", lastStdout(res))
	}
}
