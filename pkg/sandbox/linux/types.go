//go:build linux

package linux

// Limits 底层执行限额（与上层 sandbox.Limits 对应，避免包循环）。
type Limits struct {
	CPUMs      int64
	ClockMs    int64
	MemoryKb   int64
	StackKb    int64
	OutputKb   int64
	Proc       int64
	Network    bool
	FileSizeKb int64
}

// Result 单步执行结果（含计量字段）。
type Result struct {
	Status     string
	ExitCode   int
	Signal     int
	TimeMs     int64 // CPU 时间
	WallTimeMs int64 // 墙钟
	MemoryKb   int64 // 峰值内存
	Stdout     string
	Stderr     string
	Message    string
	OOMKilled  bool
	UsageSrc   string
}

const (
	StatusAccepted         = "Accepted"
	StatusTLE              = "TimeLimitExceeded"
	StatusMLE              = "MemoryLimitExceeded"
	StatusOLE              = "OutputLimitExceeded"
	StatusNonZeroExit      = "NonZeroExit"
	StatusSignalled        = "Signalled"
	StatusDangerousSyscall = "DangerousSyscall"
	StatusFileError        = "FileError"
	StatusInternalError    = "InternalError"
)
