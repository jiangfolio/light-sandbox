//go:build !linux

package linux

type Limits struct {
	CPUMs, ClockMs, MemoryKb, StackKb, OutputKb, Proc, FileSizeKb int64
	Network                                                       bool
}

type Result struct {
	Status     string
	ExitCode   int
	Signal     int
	TimeMs     int64
	WallTimeMs int64
	MemoryKb   int64
	Stdout     string
	Stderr     string
	Message    string
	OOMKilled  bool
	UsageSrc   string
}

type UsageStats struct {
	MemoryPeakKb, MemoryCurrentKb, CPUTimeMs, PidsPeak int64
	OOMKilled                                          bool
	Source                                             string
}

type CgroupVersion int

const (
	CgroupNone CgroupVersion = iota
	CgroupV1
	CgroupV2
	CgroupHybrid
)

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
