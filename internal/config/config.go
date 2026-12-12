package config

import (
	"fmt"
	"strings"

	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/zrpc"
)

// Config 单应用配置：HTTP + gRPC（仅 health）+ 沙箱引擎 + etcd 注册 + NATS 队列。
// etcd 与 NATS 为必须接入项；鉴权账号密码可选（不填则无鉴权直连）。
type Config struct {
	rest.RestConf
	RpcServerConf zrpc.RpcServerConf `json:",optional"`
	Http          Toggle             `json:",optional"`
	Grpc          Toggle             `json:",optional"`
	Sandbox       SandboxConf
	EtcdRegistry  EtcdConf // 命名避免与 RpcServerConf 内嵌的 Etcd 冲突
	Nats          NatsConf
}

// Toggle 协议开关。
type Toggle struct {
	Enabled bool `json:",default=true"`
}

// SandboxConf 执行引擎配置。
type SandboxConf struct {
	PoolSize       int              `json:",default=4"`
	MaxConcurrent  int              `json:",default=8"`
	WorkDir        string           `json:",default=/var/tmp/light-sandbox"`
	CgroupRoot     string           `json:",optional"`
	Seccomp        bool             `json:",default=true"`
	NetworkDefault bool             `json:",default=false"`
	RequireCgroup  bool             `json:",default=true"`
	CompileCache   CompileCacheConf `json:",optional"`
	DefaultLimits  LimitsConf       `json:",optional"`     // 运行步默认
	CompileLimits  LimitsConf       `json:",optional"`     // 编译步默认（与运行分离）
	MaxTestCases   int              `json:",default=2048"` // 单次多测上限
	FilesRoot      string           `json:",optional"`     // 工作区文件根（NFS 挂载点）；空则 WorkDir/files
	TestCaseRoot   string           `json:",optional"`     // 测点根（NFS 挂载点）；空则 WorkDir/cases
	OutputRoot     string           `json:",optional"`     // 多测结果落盘根（NFS 挂载点）；空则 WorkDir/outputs
}

// CompileCacheConf 编译产物磁盘缓存（多节点共享时指向 NFS 挂载点）。
type CompileCacheConf struct {
	Enabled    bool   `json:",default=true"`
	TTLSeconds int    `json:",default=604800"` // 默认 7 天
	MaxEntries int    `json:",default=1024"`
	Dir        string `json:",optional"` // 空则 WorkDir/compile-cache；共享部署指向 NFS
}

// LimitsConf 默认资源限额。
type LimitsConf struct {
	CpuMs      int64 `json:",default=1000"`
	ClockMs    int64 `json:",default=3000"`
	MemoryKb   int64 `json:",default=262144"`
	StackKb    int64 `json:",default=65536"`
	OutputKb   int64 `json:",default=16384"`
	Proc       int64 `json:",default=64"`
	FileSizeKb int64 `json:",default=49152"`
}

// EtcdConf 服务发现注册。
type EtcdConf struct {
	Endpoints       []string `json:",optional"`
	DialTimeoutMs   int      `json:",default=5000"`
	Prefix          string   `json:",default=/light-sandbox/nodes"`
	NodeID          string   `json:",optional"` // 空则 hostname+随机后缀
	AdvertiseHTTP   string   `json:",optional"` // 空则 Host:Port；通配地址自动替换为本机出口 IP
	AdvertiseGRPC   string   `json:",optional"` // 空则 ListenOn；通配地址自动替换为本机出口 IP
	LeaseTTLSeconds int      `json:",default=15"`
	Username        string   `json:",optional"` // 可选；开启 etcd 鉴权时配置
	Password        string   `json:",optional"`
}

// NatsConf NATS JetStream 任务队列。
type NatsConf struct {
	Url             string `json:",optional"`
	SubmitStream    string `json:",optional"`
	ResultStream    string `json:",optional"`
	SubmitSubject   string `json:",optional"`
	ResultSubject   string `json:",optional"`
	Durable         string `json:",optional"`  // 同名 durable + 队列组实现多节点共享消费
	Concurrency     int    `json:",default=0"` // 0 => Sandbox.MaxConcurrent
	AckWaitSeconds  int    `json:",default=30"`
	MaxDeliver      int    `json:",default=5"`
	CredentialsFile string `json:",optional"` // NATS 侧 nkey/creds（可选）
	Username        string `json:",optional"` // 可选；开启 NATS 鉴权时配置
	Password        string `json:",optional"`
}

// Validate 启动校验。
func (c *Config) Validate() error {
	if c.Sandbox.WorkDir == "" {
		return fmt.Errorf("Sandbox.WorkDir 不能为空")
	}
	if c.MaxBytes < 0 {
		return fmt.Errorf("MaxBytes 非法")
	}
	if c.Sandbox.CompileCache.TTLSeconds < 0 || c.Sandbox.CompileCache.MaxEntries < 0 {
		return fmt.Errorf("CompileCache TTL/MaxEntries 非法")
	}
	if c.Sandbox.MaxTestCases < 0 {
		return fmt.Errorf("Sandbox.MaxTestCases 非法")
	}
	if len(c.EtcdRegistry.Endpoints) == 0 {
		return fmt.Errorf("EtcdRegistry.Endpoints 不能为空")
	}
	if c.EtcdRegistry.LeaseTTLSeconds < 0 {
		return fmt.Errorf("EtcdRegistry.LeaseTTLSeconds 非法")
	}
	if strings.TrimSpace(c.Nats.Url) == "" {
		return fmt.Errorf("Nats.Url 不能为空")
	}
	if strings.TrimSpace(c.Nats.SubmitSubject) == "" ||
		strings.TrimSpace(c.Nats.ResultSubject) == "" ||
		strings.TrimSpace(c.Nats.Durable) == "" {
		return fmt.Errorf("Nats 的 SubmitSubject/ResultSubject/Durable 不能为空")
	}
	if c.Nats.Concurrency < 0 || c.Nats.AckWaitSeconds < 0 || c.Nats.MaxDeliver < 0 {
		return fmt.Errorf("Nats 并发/重试参数非法")
	}
	return nil
}
