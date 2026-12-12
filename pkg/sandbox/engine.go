package sandbox

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	"github.com/jiangbyte/light-sandbox/pkg/sandbox/linux"
)

// Executor 对外执行接口。
type Executor interface {
	Run(ctx context.Context, req *RunRequest) (*RunResult, error)
	Health() HealthInfo
}

// HealthInfo 健康检查信息。
type HealthInfo struct {
	OK            bool   `json:"ok"`
	Cgroup        bool   `json:"cgroup"`
	CgroupVersion string `json:"cgroup_version,omitempty"`
	CgroupRoot    string `json:"cgroup_root,omitempty"`
	PoolSize      int    `json:"pool_size"`
	MaxConcurrent int    `json:"max_concurrent"`
	InFlight      int64  `json:"in_flight"`
	Seccomp       bool   `json:"seccomp"`
	CacheEnabled  bool   `json:"cache_enabled,omitempty"`
	CacheHits     int64  `json:"cache_hits,omitempty"`
	CacheMisses   int64  `json:"cache_misses,omitempty"`
}

// Engine 编排语言步骤与底层 Runner。
type Engine struct {
	cfg      EngineConfig
	runner   *linux.Runner
	cgroup   *linux.CgroupManager
	cache    *CompileCache
	sem      chan struct{}
	inFlight atomic.Int64
}

// NewEngine 初始化 cgroup（v1/v2）、runner 与并发闸门。
func NewEngine(cfg EngineConfig) (*Engine, error) {
	if cfg.WorkDir == "" {
		cfg.WorkDir = "/var/tmp/light-sandbox"
	}
	if cfg.MaxConcurrent <= 0 {
		cfg.MaxConcurrent = 8
	}
	if cfg.PoolSize <= 0 {
		cfg.PoolSize = 4
	}
	if cfg.DefaultLimits.CPUMs == 0 {
		cfg.DefaultLimits = DefaultLimits()
	}
	if cfg.CompileLimits.CPUMs == 0 {
		cfg.CompileLimits = DefaultCompileLimits()
	}
	if cfg.MaxTestCases <= 0 {
		cfg.MaxTestCases = DefaultMaxTestCases
	}
	if cfg.FilesRoot == "" {
		cfg.FilesRoot = filepath.Join(cfg.WorkDir, "files")
	}
	if cfg.TestCaseRoot == "" {
		cfg.TestCaseRoot = filepath.Join(cfg.WorkDir, "cases")
	}
	if cfg.OutputRoot == "" {
		cfg.OutputRoot = filepath.Join(cfg.WorkDir, "outputs")
	}

	cg, err := linux.DetectAndOpenCgroup(cfg.CgroupRoot)
	if err != nil {
		if cfg.RequireCgroup {
			return nil, fmt.Errorf("cgroup 不可用: %w", err)
		}
		cg = nil
	}

	runner, err := linux.NewRunner(cfg.WorkDir, cg, cfg.Seccomp, cfg.SelfPath)
	if err != nil {
		return nil, err
	}

	cacheCfg := cfg.CompileCache
	if cacheCfg.Dir == "" {
		cacheCfg.Dir = filepath.Join(cfg.WorkDir, "compile-cache")
	}
	cache, err := NewCompileCache(cacheCfg)
	if err != nil {
		return nil, fmt.Errorf("编译缓存: %w", err)
	}

	return &Engine{
		cfg:    cfg,
		runner: runner,
		cgroup: cg,
		cache:  cache,
		sem:    make(chan struct{}, cfg.MaxConcurrent),
	}, nil
}

func (e *Engine) Health() HealthInfo {
	cgOK := e.cgroup != nil && e.cgroup.Available()
	root := ""
	ver := ""
	if e.cgroup != nil {
		root = e.cgroup.Root()
		switch e.cgroup.Version() {
		case linux.CgroupV1:
			ver = "v1"
		case linux.CgroupV2:
			ver = "v2"
		case linux.CgroupHybrid:
			ver = "hybrid"
		}
	}
	hits, misses := int64(0), int64(0)
	if e.cache != nil {
		hits, misses = e.cache.Stats()
	}
	return HealthInfo{
		OK:            true,
		Cgroup:        cgOK,
		CgroupVersion: ver,
		CgroupRoot:    root,
		PoolSize:      e.cfg.PoolSize,
		MaxConcurrent: e.cfg.MaxConcurrent,
		InFlight:      e.inFlight.Load(),
		Seccomp:       e.cfg.Seccomp,
		CacheEnabled:  e.cache != nil && e.cache.Enabled(),
		CacheHits:     hits,
		CacheMisses:   misses,
	}
}

func (e *Engine) Run(ctx context.Context, req *RunRequest) (*RunResult, error) {
	if req == nil {
		return nil, fmt.Errorf("空请求")
	}

	select {
	case e.sem <- struct{}{}:
		defer func() { <-e.sem }()
	default:
		return nil, ErrBusy
	}
	e.inFlight.Add(1)
	defer e.inFlight.Add(-1)

	// 1. 运行限额：请求 limits 覆盖 DefaultLimits；网络仅运行步可开
	runLim := MergeLimits(e.cfg.DefaultLimits, req.Limits)
	runLim.Network = req.Limits.Network
	// 2. 编译限额：独立 CompileLimits；编译始终禁网
	compileLim := e.cfg.CompileLimits
	compileLim.Network = false

	// 3. 解析测点：test_case_dir 扫目录，否则单次空输入
	multi := strings.TrimSpace(req.TestCaseDir) != ""
	cases, err := e.resolveCases(req)
	if err != nil {
		return &RunResult{Status: StatusFileError, Message: err.Error(), Steps: []StepResult{}}, nil
	}

	steps, err := ResolveSteps(req)
	if err != nil {
		return &RunResult{Status: StatusFileError, Message: err.Error(), Steps: []StepResult{}}, nil
	}

	// 4. 准备工作区：解析 files_dir，并把 NFS 上的整目录复制进沙箱
	srcDir := ""
	if strings.TrimSpace(req.FilesDir) != "" {
		srcDir, err = linux.SafeJoin(e.cfg.FilesRoot, req.FilesDir)
		if err != nil {
			return &RunResult{Status: StatusFileError, Message: "非法 files_dir", Steps: []StepResult{}}, nil
		}
		if st, statErr := os.Stat(srcDir); statErr != nil || !st.IsDir() {
			return &RunResult{Status: StatusFileError, Message: "工作区文件目录不存在", Steps: []StepResult{}}, nil
		}
	}
	workDir, err := e.runner.PrepareWorkdir()
	if err != nil {
		return &RunResult{Status: StatusFileError, Message: "准备文件失败", Steps: []StepResult{}}, nil
	}
	defer e.runner.CleanupWorkdir(workDir)
	if srcDir != "" {
		if err := copyFilesInto(workDir, srcDir); err != nil {
			return &RunResult{Status: StatusFileError, Message: err.Error(), Steps: []StepResult{}}, nil
		}
	}

	compileStepLim := toLinuxLimits(compileLim)
	runStepLim := toLinuxLimits(runLim)
	origBuild := steps[:len(steps)-1]
	buildSteps := origBuild
	stepOut := make([]StepResult, 0, len(steps))

	// 5. 有编译步且声明 artifacts 时先查缓存；命中则跳过真实编译
	cacheKey := ""
	cacheHit := false
	if len(buildSteps) > 0 && len(req.Artifacts) > 0 && e.cache != nil && e.cache.Enabled() {
		if key, kerr := CompileCacheKey(req.Language, buildSteps, srcDir); kerr == nil {
			cacheKey = key
			if e.cache.Get(cacheKey, workDir) {
				cacheHit = true
				buildSteps = nil
			}
		}
	}
	if cacheHit {
		for i, step := range origBuild {
			stepOut = append(stepOut, cachedStepResult(i, step.Name))
		}
	}

	// 6. 未命中则执行编译（宽限额），成功后按 artifacts 写入缓存
	for i, step := range buildSteps {
		env := append(append([]string{}, req.Env...), step.Env...)
		env = absolutizeWorkdirEnv(env, e.runner.WorkMount)
		raw := e.runner.RunStep(ctx, workDir, step.Command, "", env, compileStepLim)
		sr := stepFromLinux(i, step.Name, false, raw)
		if step.Name == "compile" && sr.Status == StatusNonZeroExit {
			sr.Message = "编译失败"
		}
		stepOut = append(stepOut, sr)
		if sr.Status != StatusAccepted {
			return &RunResult{Status: sr.Status, Message: sr.Message, Steps: stepOut}, nil
		}
	}
	if cacheKey != "" && !cacheHit && len(origBuild) > 0 && len(req.Artifacts) > 0 {
		_ = e.cache.Put(cacheKey, req.Language, workDir, req.Artifacts)
	}

	// 7. 运行步：按测点执行；多测明细落盘，JSON 不展开 cases
	runStep := steps[len(steps)-1]
	runEnv := append(append([]string{}, req.Env...), runStep.Env...)
	runEnv = absolutizeWorkdirEnv(runEnv, e.runner.WorkMount)
	runIndex := len(steps) - 1

	var absOut, relOut string
	if multi {
		absOut, relOut, err = e.prepareOutputDir()
		if err != nil {
			return &RunResult{Status: StatusFileError, Message: err.Error(), Steps: stepOut}, nil
		}
	}

	caseResults := make([]ExecResult, 0, len(cases))
	for _, tc := range cases {
		if err := ctx.Err(); err != nil {
			break
		}
		raw := e.runner.RunStep(ctx, workDir, runStep.Command, tc.StdinPath, runEnv, runStepLim)
		cr := execFromLinux(tc.ID, raw)
		if multi {
			if err := writeCaseOutputs(e.cfg.OutputRoot, relOut, absOut, &cr); err != nil {
				return &RunResult{Status: StatusFileError, Message: err.Error(), Steps: stepOut}, nil
			}
		}
		caseResults = append(caseResults, cr)
		if req.StopOnFail && caseResults[len(caseResults)-1].Status != StatusAccepted {
			break
		}
	}

	out := &RunResult{Steps: nil}
	if multi {
		casesFile, err := writeCasesJSONL(absOut, relOut, caseResults)
		if err != nil {
			return &RunResult{Status: StatusFileError, Message: err.Error(), Steps: stepOut}, nil
		}
		runSR := aggregateRunStep(runIndex, runStep.Name, caseResults, true)
		stepOut = append(stepOut, runSR)
		out.Status = runSR.Status
		out.Message = runSR.Message
		out.CaseCount = len(cases)
		out.CaseFinished = len(caseResults)
		out.CasesFile = casesFile
		out.OutputDir = relOut
		out.Steps = stepOut
		return out, nil
	}

	runSR := aggregateRunStep(runIndex, runStep.Name, caseResults, false)
	stepOut = append(stepOut, runSR)
	return &RunResult{Status: runSR.Status, Message: runSR.Message, Steps: stepOut}, nil
}

// aggregateRunStep 将测点列表汇聚为运行步 StepResult（平铺计量 + cases）。
// multiFile：多测落盘模式，cases 恒为 [] 且不把 stdout 填进平铺字段。
func aggregateRunStep(index int, name string, cases []ExecResult, multiFile bool) StepResult {
	if name == "" {
		name = "run"
	}
	if len(cases) == 0 {
		return StepResult{
			Index: index, Name: name, Cached: false,
			Status: StatusInternalError, Message: "无子任务结果",
			Cases: []ExecResult{},
		}
	}
	if !multiFile && len(cases) == 1 {
		c := cases[0]
		return StepResult{
			Index: index, Name: name, Cached: false,
			Status: c.Status, ExitCode: c.ExitCode, Signal: c.Signal,
			TimeMs: c.TimeMs, WallTimeMs: c.WallTimeMs, MemoryKb: c.MemoryKb,
			Stdout: c.Stdout, Stderr: c.Stderr, Message: c.Message, OOMKilled: c.OOMKilled,
			Cases: []ExecResult{c},
		}
	}
	// 1. 初始化平铺字段；执行态默认 Accepted，遇首个非 Accepted 子任务则覆盖
	out := StepResult{
		Index: index, Name: name, Cached: false,
		Status: StatusAccepted, Cases: []ExecResult{},
	}
	if !multiFile {
		out.Cases = cases
	}
	// 2. 汇聚 CPU/内存峰值、墙钟求和、OOM；透传首个异常子任务的 exit/message
	for _, c := range cases {
		if c.TimeMs > out.TimeMs {
			out.TimeMs = c.TimeMs
		}
		if c.MemoryKb > out.MemoryKb {
			out.MemoryKb = c.MemoryKb
		}
		out.WallTimeMs += c.WallTimeMs
		if c.OOMKilled {
			out.OOMKilled = true
		}
		if out.Status == StatusAccepted && c.Status != StatusAccepted {
			out.Status = c.Status
			out.ExitCode = c.ExitCode
			out.Signal = c.Signal
			out.Message = c.Message
			if !multiFile {
				out.Stdout = c.Stdout
				out.Stderr = c.Stderr
			}
		}
	}
	// 3. 非落盘且全部正常时，stdout/stderr 取首个非空便于扫一眼
	if !multiFile && out.Status == StatusAccepted {
		for _, c := range cases {
			if out.Stdout == "" && c.Stdout != "" {
				out.Stdout = c.Stdout
			}
			if out.Stderr == "" && c.Stderr != "" {
				out.Stderr = c.Stderr
			}
		}
	}
	return out
}

func cachedStepResult(index int, name string) StepResult {
	if name == "" {
		name = "compile"
	}
	return StepResult{
		Index: index, Name: name, Cached: true,
		Status: StatusAccepted, Cases: []ExecResult{},
	}
}

func stepFromLinux(index int, name string, cached bool, r linux.Result) StepResult {
	if name == "" {
		name = "compile"
	}
	return StepResult{
		Index: index, Name: name, Cached: cached,
		Status: Status(r.Status), ExitCode: r.ExitCode, Signal: r.Signal,
		TimeMs: r.TimeMs, WallTimeMs: r.WallTimeMs, MemoryKb: r.MemoryKb,
		Stdout: r.Stdout, Stderr: r.Stderr, Message: r.Message, OOMKilled: r.OOMKilled,
		Cases: []ExecResult{},
	}
}

func execFromLinux(id string, r linux.Result) ExecResult {
	return ExecResult{
		ID: id, Status: Status(r.Status), ExitCode: r.ExitCode, Signal: r.Signal,
		TimeMs: r.TimeMs, WallTimeMs: r.WallTimeMs, MemoryKb: r.MemoryKb,
		Stdout: r.Stdout, Stderr: r.Stderr, Message: r.Message, OOMKilled: r.OOMKilled,
	}
}

// LastStep 返回流水线最后一步（通常为 run）；无则 nil。
func (r *RunResult) LastStep() *StepResult {
	if r == nil || len(r.Steps) == 0 {
		return nil
	}
	return &r.Steps[len(r.Steps)-1]
}

// absolutizeWorkdirEnv 将相对 GOCACHE/GOPATH 转为沙箱内统一挂载点绝对路径。
func absolutizeWorkdirEnv(env []string, workMount string) []string {
	out := make([]string, len(env))
	for i, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		if ok && (k == "GOCACHE" || k == "GOPATH") && v != "" && !filepath.IsAbs(v) {
			base := workMount
			if base == "" {
				base = "."
			}
			out[i] = k + "=" + filepath.Join(base, v)
			continue
		}
		out[i] = kv
	}
	return out
}

func toLinuxLimits(l Limits) linux.Limits {
	return linux.Limits{
		CPUMs: l.CPUMs, ClockMs: l.ClockMs, MemoryKb: l.MemoryKb,
		StackKb: l.StackKb, OutputKb: l.OutputKb, Proc: l.Proc,
		Network: l.Network, FileSizeKb: l.FileSizeKb,
	}
}

var ErrBusy = fmt.Errorf("沙箱繁忙，请稍后重试")
