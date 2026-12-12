//go:build linux

package linux

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// Runner 负责在隔离环境中执行单步命令。
type Runner struct {
	WorkRoot  string
	WorkMount string // 沙箱内统一挂载点（WorkRoot 之外）
	Cgroup    *CgroupManager
	Seccomp   bool
	SelfPath  string
}

func NewRunner(workRoot string, cg *CgroupManager, seccomp bool, selfPath string) (*Runner, error) {
	self := selfPath
	if self == "" {
		var err error
		self, err = os.Executable()
		if err != nil {
			return nil, err
		}
	}
	if err := os.MkdirAll(workRoot, 0o755); err != nil {
		return nil, err
	}
	workMount := DeriveWorkMount(workRoot)
	if err := os.MkdirAll(workMount, 0o755); err != nil {
		return nil, fmt.Errorf("创建统一挂载点: %w", err)
	}
	return &Runner{WorkRoot: workRoot, WorkMount: workMount, Cgroup: cg, Seccomp: seccomp, SelfPath: self}, nil
}

func (r *Runner) PrepareWorkdir() (string, error) {
	return ensureWorkTree(r.WorkRoot)
}

func (r *Runner) CleanupWorkdir(dir string) {
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
}

// RunStep 在沙箱中执行单步，并合并 cgroup + rusage 计量。
// stdinFile 非空时从文件读标准输入；为空则子进程读 /dev/null（空输入）。
func (r *Runner) RunStep(ctx context.Context, workDir string, command []string, stdinFile string, env []string, lim Limits) Result {
	if len(command) == 0 {
		return Result{Status: StatusFileError, Message: "空命令"}
	}
	absWork, err := absWorkDir(workDir)
	if err != nil {
		return Result{Status: StatusInternalError, Message: "工作目录无效"}
	}

	workMount := r.WorkMount
	if workMount == "" {
		workMount = DeriveWorkMount(r.WorkRoot)
	}
	argv := append([]string{}, command...)
	if !filepath.IsAbs(argv[0]) && !strings.Contains(argv[0], "/") {
		if p, err := exec.LookPath(argv[0]); err == nil {
			argv[0] = p
		}
	} else if strings.HasPrefix(argv[0], "./") || !filepath.IsAbs(argv[0]) {
		// 相对路径落到统一挂载点，避免暴露宿主机 job-* 路径
		argv[0] = filepath.Join(workMount, argv[0])
	}
	for i := range argv {
		argv[i] = MapToSandboxPath(absWork, workMount, argv[i])
	}
	env = mapEnvToSandbox(env, absWork, workMount)

	cfg := BootstrapConfig{
		WorkDir:       absWork, // bind 源：本作业私有目录
		WorkMount:     workMount,
		ReadonlyBinds: CollectReadonlyBinds(argv, env),
		Command:       argv,
		Env:           env,
		Limits:        lim,
		Seccomp:       r.Seccomp,
		Network:       lim.Network,
	}
	cfgFile, err := os.CreateTemp(absWork, ".boot-*.json")
	if err != nil {
		return Result{Status: StatusInternalError, Message: "无法创建引导配置"}
	}
	cfgPath := cfgFile.Name()
	if err := json.NewEncoder(cfgFile).Encode(&cfg); err != nil {
		_ = cfgFile.Close()
		return Result{Status: StatusInternalError, Message: "写入引导配置失败"}
	}
	_ = cfgFile.Close()

	var handle *CgroupHandle
	var cgFD *os.File
	if r.Cgroup != nil && r.Cgroup.Available() {
		handle, err = r.Cgroup.Create(lim)
		if err != nil {
			return Result{Status: StatusInternalError, Message: "创建 cgroup 失败"}
		}
		defer r.Cgroup.Destroy(handle)
		if cgFD, err = handle.OpenDirFD(); err == nil {
			defer cgFD.Close()
		}
	}

	stdoutW := newLimitedWriter(lim.OutputKb)
	stderrW := newLimitedWriter(lim.OutputKb)

	cmd := exec.Command(r.SelfPath)
	cmd.Dir = absWork
	cmd.Env = []string{envBootstrap + "=1", envConfig + "=" + cfgPath}
	if stdinFile != "" {
		inFile, err := os.Open(stdinFile)
		if err != nil {
			return Result{Status: StatusFileError, Message: "打开测点输入失败"}
		}
		defer inFile.Close()
		cmd.Stdin = inFile
	}
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW

	cloneFlags := uintptr(unix.CLONE_NEWUSER | unix.CLONE_NEWNS | unix.CLONE_NEWPID |
		unix.CLONE_NEWUTS | unix.CLONE_NEWIPC)
	if !lim.Network {
		cloneFlags |= unix.CLONE_NEWNET
	}
	uid := os.Getuid()
	gid := os.Getgid()
	sysAttr := &syscall.SysProcAttr{
		Cloneflags:                 cloneFlags,
		UidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: uid, Size: 1}},
		GidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: gid, Size: 1}},
		GidMappingsEnableSetgroups: false,
		Pdeathsig:                  syscall.SIGKILL,
	}
	if cgFD != nil {
		sysAttr.UseCgroupFD = true
		sysAttr.CgroupFD = int(cgFD.Fd())
	}
	cmd.SysProcAttr = sysAttr

	start := time.Now()
	if err := cmd.Start(); err != nil {
		if cgFD != nil && sysAttr.UseCgroupFD {
			sysAttr.UseCgroupFD = false
			sysAttr.CgroupFD = 0
			cmd.SysProcAttr = sysAttr
			err = cmd.Start()
		}
		if err != nil {
			return Result{Status: StatusInternalError, Message: "启动沙箱失败", Stderr: err.Error()}
		}
		if handle != nil {
			_ = r.Cgroup.AddProc(handle, cmd.Process.Pid)
		}
	} else if handle != nil && (cgFD == nil || !sysAttr.UseCgroupFD) {
		_ = r.Cgroup.AddProc(handle, cmd.Process.Pid)
	}

	// 运行中采样 peak（兼容无 memory.peak 的内核）
	samplePeak := int64(0)
	sampleDone := make(chan struct{})
	if handle != nil {
		go func() {
			ticker := time.NewTicker(20 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-sampleDone:
					return
				case <-ticker.C:
					u := r.Cgroup.Usage(handle)
					if u.MemoryPeakKb > samplePeak {
						samplePeak = u.MemoryPeakKb
					}
					if u.MemoryCurrentKb > samplePeak {
						samplePeak = u.MemoryCurrentKb
					}
				}
			}
		}()
	}

	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	clock := time.Duration(lim.ClockMs) * time.Millisecond
	if clock <= 0 {
		clock = 3 * time.Second
	}

	var waitErr error
	timedOut := false
	select {
	case waitErr = <-done:
	case <-time.After(clock):
		timedOut = true
		_ = cmd.Process.Kill()
		waitErr = <-done
	case <-ctx.Done():
		_ = cmd.Process.Kill()
		waitErr = <-done
	}
	close(sampleDone)

	wallMs := time.Since(start).Milliseconds()

	// 先读计量再 Destroy（defer 仍会再 Destroy 一次，幂等）
	usage := UsageStats{}
	if handle != nil {
		usage = r.Cgroup.Usage(handle)
	}
	if samplePeak > usage.MemoryPeakKb {
		usage.MemoryPeakKb = samplePeak
		if usage.Source == "" {
			usage.Source = "sample"
		} else {
			usage.Source += "+sample"
		}
	}

	var ruCPU, ruMem int64
	if ee, ok := waitErr.(*exec.ExitError); ok {
		if rusage, ok := ee.SysUsage().(*syscall.Rusage); ok {
			ruCPU, ruMem = rusageOf(rusage)
		}
	}
	// CPU：优先 cgroup 树计量，其次 rusage；禁止用墙钟充数（sleep 会虚高）
	cpuMs := usage.CPUTimeMs
	if cpuMs <= 0 {
		cpuMs = ruCPU
		if usage.Source == "" && ruCPU > 0 {
			usage.Source = "rusage"
		}
	}
	// 内存：cgroup peak（含采样）优先；无 cgroup 时用 MaxRSS
	memKb := usage.MemoryPeakKb
	if memKb <= 0 {
		memKb = ruMem
		if usage.Source == "" && ruMem > 0 {
			usage.Source = "rusage"
		}
	}

	secrets := DefaultRedactSecrets(absWork, r.WorkRoot, workMount, r.SelfPath)
	result := Result{
		TimeMs:     cpuMs,
		WallTimeMs: wallMs,
		MemoryKb:   memKb,
		Stdout:     RedactPaths(stdoutW.String(), secrets),
		Stderr:     RedactPaths(stderrW.String(), secrets),
		OOMKilled:  usage.OOMKilled,
		UsageSrc:   usage.Source,
	}
	if stdoutW.Exceeded() || stderrW.Exceeded() {
		result.Status = StatusOLE
		result.Message = "输出超限"
		return result
	}

	out := finalizeStatus(result, waitErr, lim, timedOut, wallMs, cpuMs, memKb, usage.OOMKilled)
	out.Message = RedactPaths(out.Message, secrets)
	return out
}

// mapEnvToSandbox 将环境变量中的宿主机作业路径改写为统一挂载点。
func mapEnvToSandbox(env []string, hostWork, workMount string) []string {
	if len(env) == 0 {
		return env
	}
	out := make([]string, len(env))
	for i, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			out[i] = kv
			continue
		}
		out[i] = k + "=" + MapToSandboxPath(hostWork, workMount, v)
	}
	return out
}

func finalizeStatus(result Result, waitErr error, lim Limits, timedOut bool, wallMs, cpuMs, memKb int64, oom bool) Result {

	// OOM / 内存触顶优先
	if oom || (lim.MemoryKb > 0 && memKb >= lim.MemoryKb) {
		result.Status = StatusMLE
		result.Message = "内存超限"
		return result
	}

	if timedOut || (lim.CPUMs > 0 && cpuMs >= lim.CPUMs) || (lim.ClockMs > 0 && wallMs >= lim.ClockMs && timedOut) {
		result.Status = StatusTLE
		result.Message = "超时"
		return result
	}
	if timedOut {
		result.Status = StatusTLE
		result.Message = "超时"
		return result
	}

	if waitErr == nil {
		result.Status = StatusAccepted
		result.ExitCode = 0
		return result
	}

	if ee, ok := waitErr.(*exec.ExitError); ok {
		ws := ee.Sys().(syscall.WaitStatus)
		result.ExitCode = ws.ExitStatus()
		if ws.Signaled() {
			sig := ws.Signal()
			result.Signal = int(sig)
			switch sig {
			case unix.SIGSYS:
				result.Status = StatusDangerousSyscall
				result.Message = "危险系统调用"
			case unix.SIGXCPU:
				result.Status = StatusTLE
				result.Message = "超时"
			case unix.SIGKILL:
				if oom || (lim.MemoryKb > 0 && memKb >= lim.MemoryKb*8/10) {
					result.Status = StatusMLE
					result.Message = "内存超限"
				} else if timedOut || (lim.ClockMs > 0 && wallMs >= lim.ClockMs) || (lim.CPUMs > 0 && cpuMs >= lim.CPUMs) {
					result.Status = StatusTLE
					result.Message = "超时"
				} else {
					result.Status = StatusSignalled
					result.Message = fmt.Sprintf("信号 %d", int(sig))
				}
			default:
				result.Status = StatusSignalled
				result.Message = fmt.Sprintf("信号 %d", int(sig))
			}
			return result
		}
		if strings.Contains(result.Stderr, "Bad system call") {
			result.Status = StatusDangerousSyscall
			result.Message = "危险系统调用"
			return result
		}
		result.Status = StatusNonZeroExit
		return result
	}

	result.Status = StatusInternalError
	result.Message = "等待进程失败"
	return result
}
