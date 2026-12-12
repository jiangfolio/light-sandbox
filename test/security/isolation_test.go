//go:build linux

package security_test

import (
	"strings"
	"sync"
	"testing"

	"github.com/jiangbyte/light-sandbox/pkg/sandbox"
)

func TestWorkspaceMountAndSiblingHidden(t *testing.T) {
	requirePython(t)
	eng := newTestEngine(t, true)

	// 1. 先占住一个兄弟作业目录，模拟并发提交（文件暂存在主协程完成）
	holdDir := stageFile(t, secFilesRoot, "main.py", "import time\ntime.sleep(1.2)\nprint('hold')\n")
	hold := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = eng.Run(t.Context(), &sandbox.RunRequest{
			FilesDir: holdDir,
			Steps:    []sandbox.Step{{Command: []string{"python3", "-u", "main.py"}}},
			Limits:   baseLimits(),
		})
		close(hold)
	}()

	code := `
import os
print('cwd', os.getcwd())
# 工作根应被 tmpfs 盖住，不应枚举到其它 job-*
root='/var/tmp/light-sandbox-sec'
if os.path.isdir(root):
    names=os.listdir(root)
    print('root_names', ','.join(names))
else:
    print('root_hidden')
`
	res := runPython(t, eng, code, baseLimits())
	<-hold
	wg.Wait()

	if res.Status != sandbox.StatusAccepted {
		t.Fatalf("status=%s err=%q", res.Status, lastStderr(res))
	}
	if strings.Contains(lastStdout(res), "job-") {
		t.Fatalf("不应看到兄弟 job 目录: %q", lastStdout(res))
	}
	// 挂载点绝对路径对外已脱敏；root 被 tmpfs 盖住后枚举为空
	if !strings.Contains(lastStdout(res), "cwd <workdir>") {
		t.Fatalf("cwd 应脱敏为 <workdir>: %q", lastStdout(res))
	}
	if !strings.Contains(lastStdout(res), "root_names") && !strings.Contains(lastStdout(res), "root_hidden") {
		t.Fatalf("应探测工作根: %q", lastStdout(res))
	}
}

func TestOutputPathRedacted(t *testing.T) {
	requirePython(t)
	eng := newTestEngine(t, true)
	code := `
import os, sys
print('cwd', os.getcwd())
# 故意带上工作根/挂载点绝对路径，响应中应被替换为占位符
sys.stderr.write('/var/tmp/light-sandbox-sec/job-leak/main.py\n')
sys.stderr.write('/var/tmp/light-sandbox-sec.ws/secret.py\n')
`
	res := runPython(t, eng, code, baseLimits())
	if res.Status != sandbox.StatusAccepted {
		t.Fatalf("status=%s err=%q", res.Status, lastStderr(res))
	}
	if strings.Contains(lastStderr(res), "/var/tmp/light-sandbox-sec") {
		t.Fatalf("工作根/挂载点路径应脱敏: err=%q", lastStderr(res))
	}
	if !strings.Contains(lastStderr(res), "<workroot>") && !strings.Contains(lastStderr(res), "<workdir>") {
		t.Fatalf("应出现路径占位符: err=%q", lastStderr(res))
	}
}

func TestHomeMasked(t *testing.T) {
	requirePython(t)
	eng := newTestEngine(t, true)
	code := `
import os
print('home_isdir', os.path.isdir('/home'))
# 宿主机真实家目录文件不应可见（仅可能存在工具链挂回的中间目录）
leak=[]
for root, dirs, files in os.walk('/home'):
    for n in list(dirs)+list(files):
        if n in ('.ssh','.bashrc','.profile','.aws','.gnupg'):
            leak.append(os.path.join(root,n))
    # 限制深度，避免工具链树过大
    if root.count(os.sep) >= 4:
        dirs[:] = []
print('leak', ','.join(leak))
try:
    open('/home/__sandbox_probe__','w').write('x')
    print('WRITTEN')
except Exception as e:
    print('DENY', type(e).__name__)
`
	res := runPython(t, eng, code, baseLimits())
	if res.Status != sandbox.StatusAccepted {
		t.Fatalf("status=%s err=%q", res.Status, lastStderr(res))
	}
	if strings.Contains(lastStdout(res), "WRITTEN") {
		t.Fatalf("/home 应只读不可写: %q", lastStdout(res))
	}
	if strings.Contains(lastStdout(res), "leak ") && !strings.Contains(lastStdout(res), "leak \n") && !strings.HasSuffix(strings.TrimSpace(lastStdout(res)), "leak") {
		// leak 行非空
		for _, line := range strings.Split(lastStdout(res), "\n") {
			if strings.HasPrefix(line, "leak ") && strings.TrimSpace(line) != "leak" {
				t.Fatalf("不应看到宿主机敏感家目录项: %q", lastStdout(res))
			}
		}
	}
}

func TestSensitivePathsMasked(t *testing.T) {
	requirePython(t)
	eng := newTestEngine(t, true)
	code := `
import os
checks=['/root', '/sys', '/boot', '/var/log', '/run/systemd', '/proc/kcore']
for p in checks:
    try:
        if os.path.isdir(p):
            n=len(os.listdir(p))
            # tmpfs 空目录可 listdir；关键是不能读到宿主机真实敏感内容
            print('DIR', p, n)
        elif os.path.exists(p):
            open(p,'rb').read(8)
            print('READ', p)
        else:
            print('MISS', p)
    except Exception as e:
        print('DENY', p, type(e).__name__)
`
	res := runPython(t, eng, code, baseLimits())
	if res.Status != sandbox.StatusAccepted {
		t.Fatalf("status=%s err=%q", res.Status, lastStderr(res))
	}
	if strings.Contains(lastStdout(res), "READ /proc/kcore") || strings.Contains(lastStdout(res), "READ /root") {
		t.Fatalf("敏感路径可读: %q", lastStdout(res))
	}
}
