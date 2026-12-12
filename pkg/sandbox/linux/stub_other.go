//go:build !linux

package linux

import (
	"context"
	"fmt"
)

func MaybeBootstrap() {}

type CgroupManager struct{}
type CgroupHandle struct{}

func DetectAndOpenCgroup(string) (*CgroupManager, error) {
	return nil, fmt.Errorf("仅支持 Linux")
}

func DetectCgroupRoot(string) (string, error) {
	return "", fmt.Errorf("仅支持 Linux")
}

func NewCgroupManager(string) *CgroupManager { return &CgroupManager{} }

func (m *CgroupManager) Available() bool        { return false }
func (m *CgroupManager) Root() string           { return "" }
func (m *CgroupManager) Version() CgroupVersion { return CgroupNone }
func (m *CgroupManager) Create(Limits) (*CgroupHandle, error) {
	return nil, fmt.Errorf("沙箱仅支持 Linux")
}
func (m *CgroupManager) AddProc(*CgroupHandle, int) error { return fmt.Errorf("沙箱仅支持 Linux") }
func (m *CgroupManager) Usage(*CgroupHandle) UsageStats   { return UsageStats{} }
func (m *CgroupManager) Destroy(*CgroupHandle)            {}

func (h *CgroupHandle) OpenDirFD() (interface{ Close() error }, error) {
	return nil, fmt.Errorf("沙箱仅支持 Linux")
}

type Runner struct {
	WorkRoot  string
	WorkMount string
}

func NewRunner(string, *CgroupManager, bool, string) (*Runner, error) {
	return nil, fmt.Errorf("沙箱仅支持 Linux")
}

func DeriveWorkMount(workRoot string) string { return workRoot + ".ws" }

func (r *Runner) PrepareWorkdir() (string, error) {
	return "", fmt.Errorf("沙箱仅支持 Linux")
}

func (r *Runner) CleanupWorkdir(string) {}

func (r *Runner) RunStep(context.Context, string, []string, string, []string, Limits) Result {
	return Result{Status: StatusInternalError, Message: "沙箱仅支持 Linux"}
}
