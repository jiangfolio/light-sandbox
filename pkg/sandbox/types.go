package sandbox

// Status 表示单次执行的结算状态。
type Status string

const (
	StatusAccepted         Status = "Accepted"
	StatusTLE              Status = "TimeLimitExceeded"
	StatusMLE              Status = "MemoryLimitExceeded"
	StatusOLE              Status = "OutputLimitExceeded"
	StatusNonZeroExit      Status = "NonZeroExit"
	StatusSignalled        Status = "Signalled"
	StatusDangerousSyscall Status = "DangerousSyscall"
	StatusFileError        Status = "FileError"
	StatusInternalError    Status = "InternalError"
)

// Limits 单次执行的资源上限。
type Limits struct {
	CPUMs      int64 `json:"cpu_ms"`
	ClockMs    int64 `json:"clock_ms"`
	MemoryKb   int64 `json:"memory_kb"`
	StackKb    int64 `json:"stack_kb"`
	OutputKb   int64 `json:"output_kb"`
	Proc       int64 `json:"proc"`
	Network    bool  `json:"network"`
	FileSizeKb int64 `json:"file_size_kb"`
}

// FileContent 写入沙箱工作目录的文件。
type FileContent struct {
	Path    string `json:"path"`
	Content []byte `json:"content"`
}

// resolvedCase 引擎内部测点：多测来自目录文件，单测来自 stdin 字符串。
type resolvedCase struct {
	ID        string
	Stdin     string // 单测内联；多测为空
	StdinPath string // 多测绝对路径；单测为空
}

// RunRequest 一次同步执行请求：files + steps（最后一步运行，前面编译）。
type RunRequest struct {
	Language    string        `json:"language,omitempty"` // 仅作编译缓存命名空间，不解析工具链
	Files       []FileContent `json:"files,omitempty"`
	Steps       []Step        `json:"steps"`
	Artifacts   []string      `json:"artifacts,omitempty"`     // 编译成功后写入缓存的相对路径
	Stdin       string        `json:"stdin,omitempty"`         // 无 test_case_dir 时作为唯一测点输入
	TestCaseDir string        `json:"test_case_dir,omitempty"` // 相对 TestCaseRoot；多测唯一入口
	StopOnFail  bool          `json:"stop_on_fail,omitempty"`
	Env         []string      `json:"env,omitempty"`
	Limits      Limits        `json:"limits"`
}

// ExecResult 单次执行单元计量（step 平铺字段与 cases[] 元素同源）。
type ExecResult struct {
	ID         string `json:"id"`
	Status     Status `json:"status"`
	ExitCode   int    `json:"exit_code"`
	Signal     int    `json:"signal"`
	TimeMs     int64  `json:"time_ms"`
	WallTimeMs int64  `json:"wall_time_ms"`
	MemoryKb   int64  `json:"memory_kb"`
	Stdout     string `json:"stdout"`
	Stderr     string `json:"stderr"`
	Message    string `json:"message"`
	OOMKilled  bool   `json:"oom_killed"`
	StdoutFile string `json:"stdout_file,omitempty"` // 相对 OutputRoot；多测落盘
	StderrFile string `json:"stderr_file,omitempty"`
}

// caseFileRecord 写入 cases.jsonl 的一行（不含 stdout/stderr 正文）。
type caseFileRecord struct {
	ID         string `json:"id"`
	Status     Status `json:"status"`
	ExitCode   int    `json:"exit_code"`
	Signal     int    `json:"signal"`
	TimeMs     int64  `json:"time_ms"`
	WallTimeMs int64  `json:"wall_time_ms"`
	MemoryKb   int64  `json:"memory_kb"`
	StdoutFile string `json:"stdout_file"`
	StderrFile string `json:"stderr_file"`
	Message    string `json:"message"`
	OOMKilled  bool   `json:"oom_killed"`
}

// StepResult 流水线一步；字段集固定，业务可用同一结构解析任意 step。
type StepResult struct {
	Index      int          `json:"index"`
	Name       string       `json:"name"`
	Cached     bool         `json:"cached"`
	Status     Status       `json:"status"`
	ExitCode   int          `json:"exit_code"`
	Signal     int          `json:"signal"`
	TimeMs     int64        `json:"time_ms"`
	WallTimeMs int64        `json:"wall_time_ms"`
	MemoryKb   int64        `json:"memory_kb"`
	Stdout     string       `json:"stdout"`
	Stderr     string       `json:"stderr"`
	Message    string       `json:"message"`
	OOMKilled  bool         `json:"oom_killed"`
	Cases      []ExecResult `json:"cases"` // 永远非 null；编译步为空；多测运行为 []；单测 1 条
}

// RunResult 一次请求的流水线结论；计量只在 steps[]。
type RunResult struct {
	Status       Status       `json:"status"`
	Message      string       `json:"message"`
	CaseCount    int          `json:"case_count,omitempty"`    // 多测：目录发现的总数
	CaseFinished int          `json:"case_finished,omitempty"` // 多测：实际跑完数
	CasesFile    string       `json:"cases_file,omitempty"`    // 相对 OutputRoot
	OutputDir    string       `json:"output_dir,omitempty"`    // 相对 OutputRoot
	Steps        []StepResult `json:"steps"`
}

// DefaultMaxTestCases 未配置时的测点上限。
const DefaultMaxTestCases = 2048

// EngineConfig 执行引擎配置。
type EngineConfig struct {
	PoolSize       int
	MaxConcurrent  int
	WorkDir        string
	CgroupRoot     string
	Seccomp        bool
	NetworkDefault bool
	RequireCgroup  bool
	DefaultLimits  Limits // 运行步默认限额；请求 limits 覆盖
	CompileLimits  Limits // 编译步限额（与运行分离，避免过紧题限卡死编译）
	RunAsUID       int
	RunAsGID       int
	SelfPath       string // 可选：沙箱引导可执行文件，默认 os.Executable
	CompileCache   CompileCacheConfig
	TestCaseRoot   string // 运维同步的测点根目录
	OutputRoot     string // 多测结果落盘根目录
	MaxTestCases   int    // 单次多测上限；<=0 用 DefaultMaxTestCases
}

// DefaultLimits 返回运行步安全默认限额。
func DefaultLimits() Limits {
	return Limits{
		CPUMs:      1000,
		ClockMs:    3000,
		MemoryKb:   262144,
		StackKb:    65536,
		OutputKb:   16384,
		Proc:       64,
		Network:    false,
		FileSizeKb: 49152,
	}
}

// DefaultCompileLimits 返回编译步默认限额（仍隔离/禁网，但资源远宽于运行题限）。
func DefaultCompileLimits() Limits {
	return Limits{
		CPUMs:      60000,
		ClockMs:    120000,
		MemoryKb:   1048576,
		StackKb:    65536,
		OutputKb:   65536,
		Proc:       256,
		Network:    false,
		FileSizeKb: 524288,
	}
}

// MergeLimits 用默认值补齐未设置字段（0 表示未设置，Network 单独处理）。
func MergeLimits(base, override Limits) Limits {
	out := base
	if override.CPUMs > 0 {
		out.CPUMs = override.CPUMs
	}
	if override.ClockMs > 0 {
		out.ClockMs = override.ClockMs
	}
	if override.MemoryKb > 0 {
		out.MemoryKb = override.MemoryKb
	}
	if override.StackKb > 0 {
		out.StackKb = override.StackKb
	}
	if override.OutputKb > 0 {
		out.OutputKb = override.OutputKb
	}
	if override.Proc > 0 {
		out.Proc = override.Proc
	}
	if override.FileSizeKb > 0 {
		out.FileSizeKb = override.FileSizeKb
	}
	out.Network = override.Network
	return out
}
