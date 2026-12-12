package svc

import (
	"fmt"
	"net"
	"time"

	"github.com/jiangbyte/light-sandbox/internal/config"
	"github.com/jiangbyte/light-sandbox/internal/netutil"
	"github.com/jiangbyte/light-sandbox/internal/queue"
	"github.com/jiangbyte/light-sandbox/internal/registry"
	"github.com/jiangbyte/light-sandbox/pkg/sandbox"
)

// ServiceContext 共享依赖：执行引擎、etcd 注册、NATS 队列。
type ServiceContext struct {
	Config   config.Config
	Executor sandbox.Executor
	Registry *registry.Registry
	Queue    *queue.Worker
}

// applyLimitsConf 用 yaml 正数字段覆盖 base（0 表示沿用 base）。
func applyLimitsConf(base sandbox.Limits, conf config.LimitsConf) sandbox.Limits {
	out := base
	if conf.CpuMs > 0 {
		out.CPUMs = conf.CpuMs
	}
	if conf.ClockMs > 0 {
		out.ClockMs = conf.ClockMs
	}
	if conf.MemoryKb > 0 {
		out.MemoryKb = conf.MemoryKb
	}
	if conf.StackKb > 0 {
		out.StackKb = conf.StackKb
	}
	if conf.OutputKb > 0 {
		out.OutputKb = conf.OutputKb
	}
	if conf.Proc > 0 {
		out.Proc = conf.Proc
	}
	if conf.FileSizeKb > 0 {
		out.FileSizeKb = conf.FileSizeKb
	}
	return out
}

// NewServiceContext 初始化沙箱引擎、etcd 注册器与 NATS 队列 worker。
func NewServiceContext(c config.Config) *ServiceContext {
	lim := applyLimitsConf(sandbox.DefaultLimits(), c.Sandbox.DefaultLimits)
	compileLim := applyLimitsConf(sandbox.DefaultCompileLimits(), c.Sandbox.CompileLimits)

	cacheTTL := time.Duration(c.Sandbox.CompileCache.TTLSeconds) * time.Second
	if cacheTTL <= 0 {
		cacheTTL = 7 * 24 * time.Hour
	}
	filesRoot := c.Sandbox.FilesRoot
	if filesRoot == "" {
		filesRoot = c.Sandbox.WorkDir + "/files"
	}
	testCaseRoot := c.Sandbox.TestCaseRoot
	if testCaseRoot == "" {
		testCaseRoot = c.Sandbox.WorkDir + "/cases"
	}
	outputRoot := c.Sandbox.OutputRoot
	if outputRoot == "" {
		outputRoot = c.Sandbox.WorkDir + "/outputs"
	}
	eng, err := sandbox.NewEngine(sandbox.EngineConfig{
		PoolSize:       c.Sandbox.PoolSize,
		MaxConcurrent:  c.Sandbox.MaxConcurrent,
		WorkDir:        c.Sandbox.WorkDir,
		CgroupRoot:     c.Sandbox.CgroupRoot,
		Seccomp:        c.Sandbox.Seccomp,
		NetworkDefault: c.Sandbox.NetworkDefault,
		RequireCgroup:  c.Sandbox.RequireCgroup,
		DefaultLimits:  lim,
		CompileLimits:  compileLim,
		MaxTestCases:   c.Sandbox.MaxTestCases,
		FilesRoot:      filesRoot,
		TestCaseRoot:   testCaseRoot,
		OutputRoot:     outputRoot,
		CompileCache: sandbox.CompileCacheConfig{
			Enabled:    c.Sandbox.CompileCache.Enabled,
			Dir:        c.Sandbox.CompileCache.Dir,
			TTL:        cacheTTL,
			MaxEntries: c.Sandbox.CompileCache.MaxEntries,
		},
	})
	if err != nil {
		panic(err)
	}

	svcCtx := &ServiceContext{
		Config:   c,
		Executor: eng,
	}

	// 注册地址：显式配置优先；通配 Host（0.0.0.0/::）自动替换为本机出口 IP。
	// 仅在需要推导时才探测，避免无谓依赖网络。
	detectedIP := ""
	if needDetectIP(c) {
		detectedIP = netutil.DetectIP()
	}
	svcCtx.Registry = registry.New(c.EtcdRegistry, registry.NodeInfo{
		NodeID:   c.EtcdRegistry.NodeID,
		HTTPAddr: netutil.AdvertiseAddr(advertiseHTTP(c), detectedIP),
		GRPCAddr: netutil.AdvertiseAddr(advertiseGRPC(c), detectedIP),
	}, func() (int64, int, bool) {
		h := eng.Health()
		return h.InFlight, h.MaxConcurrent, h.OK
	})

	natsCfg := c.Nats
	if natsCfg.Concurrency <= 0 {
		natsCfg.Concurrency = c.Sandbox.MaxConcurrent
	}
	svcCtx.Queue = queue.New(natsCfg, eng)

	return svcCtx
}

// needDetectIP 判断是否需要自动探测本机 IP（存在未显式配置的通配地址）。
func needDetectIP(c config.Config) bool {
	if c.Http.Enabled && c.EtcdRegistry.AdvertiseHTTP == "" && wildcardHost(fmt.Sprintf("%s:%d", c.Host, c.Port)) {
		return true
	}
	if c.Grpc.Enabled && c.EtcdRegistry.AdvertiseGRPC == "" && wildcardHost(c.RpcServerConf.ListenOn) {
		return true
	}
	return false
}

func wildcardHost(addr string) bool {
	if addr == "" {
		return false
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	return host == "" || host == "0.0.0.0" || host == "::"
}

func advertiseHTTP(c config.Config) string {
	if c.EtcdRegistry.AdvertiseHTTP != "" {
		return c.EtcdRegistry.AdvertiseHTTP
	}
	if !c.Http.Enabled {
		return ""
	}
	return fmt.Sprintf("%s:%d", c.Host, c.Port)
}

func advertiseGRPC(c config.Config) string {
	if c.EtcdRegistry.AdvertiseGRPC != "" {
		return c.EtcdRegistry.AdvertiseGRPC
	}
	if !c.Grpc.Enabled {
		return ""
	}
	return c.RpcServerConf.ListenOn
}
