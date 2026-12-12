<div align="center">

# light-sandbox

**Linux 代码沙箱节点**

NATS JetStream 任务队列 · etcd 服务发现 · NFS 共享存储 · Linux 强隔离

[![Go](https://img.shields.io/badge/Go-1.27+-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![go-zero](https://img.shields.io/badge/go--zero-1.9.2-blue)](https://go-zero.dev/)
[![gRPC](https://img.shields.io/badge/gRPC-Health-244c5a?logo=grpc&logoColor=white)](https://grpc.io/)
[![NATS](https://img.shields.io/badge/NATS-JetStream-27AAE1?logo=nats&logoColor=white)](https://nats.io/)
[![etcd](https://img.shields.io/badge/etcd-discovery-419EDA)](https://etcd.io/)
[![Platform](https://img.shields.io/badge/Platform-Linux-FCC624?logo=linux&logoColor=black)](https://kernel.org/)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](./LICENSE)

</div>

---

## 架构

```
业务平台 ──publish TaskSubmit──▶ NATS JetStream ──pull(durable + 队列组)──▶ 沙箱节点 A/B/...
业务平台 ◀─subscribe TaskResult── NATS JetStream ◀──publish──────────────┘
编排系统 ──GET /api/v1/health | gRPC Health──▶ 沙箱节点（健康检查，无鉴权）
服务发现   ◀──etcd lease 注册（地址/能力/负载/健康）── 沙箱节点
跨节点共享  ◀──NFS── FilesRoot / TestCaseRoot / OutputRoot / CompileCache.Dir
```

| 平面 | 组件 | 职责 |
| --- | --- | --- |
| 业务面 | NATS JetStream | 任务提交 + 结果回传（唯一执行入口） |
| 控制面 | etcd | 节点自注册 / 发现；崩溃随 lease 自动摘除 |
| 数据面 | NFS | 工作区文件、测点、结果明细、编译缓存跨节点共享 |
| 健康面 | HTTP / gRPC | `health` 探针，供容器与编排系统使用 |

**完整对接协议见 [`docs/protocol.md`](docs/protocol.md)**：消息定义、投递语义、字段表、示例代码、etcd schema、版本演进。

## 特性

| 能力 | 说明 |
| --- | --- |
| 强隔离 | user / mount / pid / ipc / uts / net namespace + cgroup v1/v2/hybrid + rlimit + seccomp |
| 任务队列 | NATS JetStream 持久队列（至少一次投递），durable + 队列组多节点共享消费 |
| 服务发现 | etcd lease 自注册（地址/能力/负载/健康），注册地址支持自动探测本机出口 IP |
| 共享存储 | 工作区文件 / 测点 / 结果 / 编译缓存指向 NFS，跨节点共享 |
| 多语言 | 无语言硬编码；任务传 `files_dir` + `steps`（镜像内置 gcc/g++/go） |
| 多测点 | `test_case_dir` 指向 NFS 测点目录；编译一次按点跑，明细落盘；`stop_on_fail` 可短路 |
| 编译缓存 | 按语言/编译命令/源码哈希复用产物；默认 TTL 7 天 |
| 可观测 | Prometheus 指标；health 暴露 cgroup/seccomp/缓存/并发状态 |

## 目录

```text
.
├── pb/               protobuf：执行契约（RunRequest/RunResponse）+ 传输包络（TaskSubmit/TaskResult）
├── docs/protocol.md  对接协议（完整契约）
├── etc/              运行配置（sandbox.yaml）
├── internal/
│   ├── queue/        NATS JetStream worker（消费 TaskSubmit → 回传 TaskResult）
│   ├── registry/     etcd lease 注册
│   ├── netutil/      本机出口 IP 探测 / 注册地址推导
│   ├── svc/          依赖装配
│   ├── logic/        pb ↔ engine 转换
│   ├── handler/ health、server/  HTTP / gRPC Health
│   └── types/        HTTP health DTO
├── pkg/sandbox/      执行引擎 + linux 隔离实现
├── deploy/           Docker / cgroup 检查脚本
└── test/
    ├── security/     安全回归（交付必过）
    └── integration/  health + NATS 任务级 e2e（嵌入式 NATS/etcd，自包含）
```

## 环境要求

| 项 | 说明 |
| --- | --- |
| OS | Linux（推荐 x86_64）；需可用 user namespace |
| cgroup | v1 / v2 / hybrid 自动探测；对应控制器目录需可写 |
| Go | 1.27+（编译本项目） |
| 语言工具链 | `gcc` / `g++` / `go`（运行镜像内置） |
| 必需依赖 | NATS Server（开启 JetStream）、etcd |
| 可选 | NFS 挂载点（多节点共享时） |

```bash
make check-cgroup   # 检查本机 cgroup 是否可用
```

无 cgroup 写权限时，安全测试会**失败**（不会静默跳过）。容器内建议 `--privileged` + `--cgroupns=host`。

## 快速开始

```bash
make build
make run          # 等价：./bin/light-sandbox -f etc/sandbox.yaml
curl -s localhost:8888/api/v1/health
```

| 服务 | 默认地址 |
| --- | --- |
| HTTP health | `http://127.0.0.1:8888/api/v1/health` |
| gRPC health | `127.0.0.1:8889` |
| Prometheus（HTTP） | `http://127.0.0.1:9091/metrics` |
| Prometheus（gRPC） | `http://127.0.0.1:9092/metrics` |

启动后节点会：连接 NATS（自动建 stream / 对账 durable consumer）、连接 etcd（lease 注册）。

## 配置

见 [`etc/sandbox.yaml`](etc/sandbox.yaml)。

| 段 | 关键项 |
| --- | --- |
| `Sandbox` | `PoolSize` / `MaxConcurrent` / `WorkDir`（本地）/ `Seccomp` / `RequireCgroup` / `MaxTestCases` / `FilesRoot` / `TestCaseRoot` / `OutputRoot` / `CompileCache` / `DefaultLimits` / `CompileLimits` |
| `Sandbox.CompileCache` | `Enabled` / `TTLSeconds`（默认 7d）/ `MaxEntries` / `Dir`（共享部署指向 NFS） |
| `EtcdRegistry` | `Endpoints`（必填）/ `Prefix`（默认 `/light-sandbox/nodes`）/ `NodeID` / `AdvertiseHTTP` / `AdvertiseGRPC` / `LeaseTTLSeconds` / `Username` / `Password`（可选） |
| `Nats` | `Url`（必填）/ `SubmitStream` / `ResultStream` / `SubmitSubject` / `ResultSubject` / `Durable` / `Concurrency` / `AckWaitSeconds` / `MaxDeliver` / `Username` / `Password` / `CredentialsFile`（可选） |
| 全局 | `MaxBytes` / `Timeout` / `Prometheus` / `Http`、`Grpc` 开关 |

### 注册地址自动探测

未显式配置 `AdvertiseHTTP` / `AdvertiseGRPC` 时：取 `Host` / `ListenOn` 的端口；若 host 为通配（`0.0.0.0` / `::`），自动探测本机出口 IP（UDP 探测 → 网卡枚举 → 主机名回退）。显式配置的地址原样使用。

### NFS 共享（多节点）

```yaml
Sandbox:
  WorkDir: /var/tmp/light-sandbox         # 本地磁盘：job-* 临时目录 + .ws 挂载点
  FilesRoot: /mnt/sandbox-nfs/files       # NFS 共享：工作区文件整目录
  TestCaseRoot: /mnt/sandbox-nfs/cases    # NFS 共享
  OutputRoot: /mnt/sandbox-nfs/outputs    # NFS 共享
  CompileCache:
    Dir: /mnt/sandbox-nfs/compile-cache   # NFS 共享
```

## 任务协议速览

详细字段与示例见 [`docs/protocol.md`](docs/protocol.md)。

```proto
message TaskSubmit { string task_id = 1; RunRequest request = 2; }
message TaskResult { string task_id = 1; string state = 2; string error = 3; RunResponse result = 4; }
```

- 提交：发布 `TaskSubmit` 到 `sandbox.tasks.submit`（protobuf），`task_id` 可空（节点生成）。
- 结果：订阅 `sandbox.tasks.result`；`state` 为 `done` / `failed`，`done` 时业务结果看 `result.status`（`Accepted` / `TimeLimitExceeded` / …）。
- 至少一次投递：结果发布成功才 Ack；繁忙延迟重投；坏消息丢弃。平台可用 `Nats-Msg-Id` 去重。
- 工作区文件走 `files_dir`（相对 `FilesRoot`，NFS），消息不再内联文件内容。
- 多测明细落 `OutputRoot`（NFS），消息只回 `output_dir` / `cases_file` 相对路径。

## 部署

镜像内置 gcc / g++ / Go。运行必须加 `--privileged --cgroupns=host`，否则 cgroup 不可用。

```bash
IMG=registry.cn-beijing.aliyuncs.com/jiangbytecr/light-sandbox:latest
docker run --rm --privileged --cgroupns=host \
  -p 8888:8888 -p 8889:8889 \
  -v /mnt/sandbox-nfs:/mnt/sandbox-nfs \
  "$IMG"
curl -s localhost:8888/api/v1/health
```

| 端口 | 用途 |
| --- | --- |
| `8888` | HTTP `/api/v1/health` |
| `8889` | gRPC `sandbox.Sandbox/Health` |

多节点部署：NFS 卷挂载到 `FilesRoot` / `TestCaseRoot` / `OutputRoot` / `CompileCache.Dir`；NATS / etcd 通过配置段接入。

```bash
make docker-build
make docker-push
```

## 测试

```bash
make test                  # 单测（引擎 / queue / registry / netutil / config）
make test-security         # 安全回归（需可写 cgroup）
make test-security-verbose
make test-e2e              # security + integration（嵌入式 NATS/etcd，自包含）
```

`test/integration` 覆盖：HTTP/gRPC health、单测任务（编译+运行）、编译失败、多测落盘、并发任务、坏消息容错。

安全回归覆盖：CPU/墙钟超时、内存与输出限制、进程数、禁网、文件系统只读、挂载/mknod 逃逸、seccomp（ptrace/unshare/setns/clone 命名空间标志、clone3→ENOSYS）、`/proc` 敏感路径、并发闸门与 workdir 清理。

GitHub Actions（[`.github/workflows/ci.yml`](.github/workflows/ci.yml)）：

| Job | 内容 |
| --- | --- |
| `Lint & Unit` | `go vet` · 单测 · build · `govulncheck` · `golangci-lint` |
| `Security & E2E` | privileged 容器跑 `test/security` + `test/integration` |

## 安全默认值

- 默认禁网、seccomp 开启、cgroup 必需
- `PR_SET_NO_NEW_PRIVS` + 清空 capability；危险 syscall（ptrace / mount / bpf / io_uring / …）KILL
- 系统目录只读、敏感路径 tmpfs 屏蔽、独立 proc（尽量 hidepid=2）、最小化 `/dev`
- seccomp：禁止 unshare/setns/mount/ptrace/mknod 等；`clone` 带 `CLONE_NEW*` 直接 KILL；`clone3` 返回 `ENOSYS`
- 工作目录可写（默认 `/var/tmp/light-sandbox`）；日志不打印完整用户代码

## 代码生成

```bash
make gen-rpc   # 修改 pb/sandbox.proto 后（需 PATH 中有 protoc + protoc-gen-go + protoc-gen-go-grpc）
```

## 故障排查

1. **启动报 cgroup / RequireCgroup**：确认控制器可写 `make check-cgroup`；容器加 `--privileged --cgroupns=host`。
2. **任务收不到结果**：确认 `Nats.Url`、subject 一致、stream 已建、日志出现 `nats worker 已就绪`。
3. **etcd 看不到节点**：确认 `EtcdRegistry.Endpoints` 与账号密码；崩溃后 key 随 lease 过期属预期。
4. **注册地址是 0.0.0.0**：确认已升级到自动探测版本，或显式配置 `AdvertiseHTTP` / `AdvertiseGRPC`。

## License

[Apache License 2.0](LICENSE) · 版权声明见 [NOTICE](NOTICE)

基于 [go-zero](https://github.com/zeromicro/go-zero)
