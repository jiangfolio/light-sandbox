# light-sandbox 对接协议

本文是业务平台接入 light-sandbox 节点的**完整契约**：消息协议、执行语义、结果落盘、服务发现与版本演进。节点只负责执行，不关心调用方；平台按本协议投递任务、订阅结果、发现节点即可。

- 协议定义：[`pb/sandbox.proto`](../pb/sandbox.proto)
- 参考实现：[`internal/queue/nats.go`](../internal/queue/nats.go)（消费）、[`internal/registry/etcd.go`](../internal/registry/etcd.go)（注册）

---

## 1. 拓扑

```
业务平台 ──publish TaskSubmit──▶ NATS JetStream ──pull(durable + 队列组)──▶ 沙箱节点 A/B/...
业务平台 ◀─subscribe TaskResult── NATS JetStream ◀──publish──────────────┘
编排系统 ──GET /api/v1/health | gRPC Health──▶ 沙箱节点（健康检查，无鉴权）
服务发现   ◀──etcd lease 注册（地址/能力/负载/健康）── 沙箱节点
跨节点共享  ◀──NFS── TestCaseRoot / OutputRoot / CompileCache.Dir
```

| 协议 | 用途 | 鉴权 |
| --- | --- | --- |
| NATS JetStream | 任务提交 + 结果回传（唯一业务入口） | 可选 user/pass 或 creds |
| etcd | 节点注册 / 发现 | 可选 user/pass |
| HTTP `GET /api/v1/health` | 健康检查（容器探针） | 无 |
| gRPC `sandbox.Sandbox/Health` | 健康检查 | 无 |
| NFS | 测点、结果明细、编译缓存共享 | 由挂载权限控制 |

**消息编码**：protobuf（`pb/sandbox.proto`），与 HTTP/gRPC 同源字段。平台用任意语言按 proto 生成客户端即可。

---

## 2. NATS 接入

### 2.1 Stream / Subject 默认值

节点启动时若 stream 不存在会自动创建（`LimitsPolicy` + 文件存储）：

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `Nats.SubmitSubject` | `sandbox.tasks.submit` | 任务提交 subject |
| `Nats.SubmitStream` | `SANDBOX_TASKS_SUBMIT` | 提交流，`MaxAge` 24h |
| `Nats.ResultSubject` | `sandbox.tasks.result` | 结果 subject |
| `Nats.ResultStream` | `SANDBOX_TASKS_RESULT` | 结果流，`MaxAge` 7d（与任务保留期对齐） |
| `Nats.Durable` | `light-sandbox-workers` | durable 名 + 队列组名，多节点共享消费 |

> 多节点部署时所有节点使用**相同的 subject / stream / durable**，即天然构成一个消费队列组：每条任务只被一个节点消费。

### 2.2 鉴权（可选）

节点按顺序选择：`Username/Password` → `CredentialsFile`（nkey/creds/TLS）→ 无鉴权直连。

```yaml
Nats:
  Url: nats://127.0.0.1:4222
  Username: admin
  Password: "infra123!"
  # CredentialsFile: /etc/nats/user.creds   # 与 Username/Password 二选一
```

### 2.3 消息定义

```proto
// 提交：platform -> node
message TaskSubmit {
  string task_id = 1;      // 可空；空则由节点生成 32 位 hex 并在结果回传
  RunRequest request = 2;  // 执行契约，见 §3
}

// 结果：node -> platform
message TaskResult {
  string task_id = 1;
  string state = 2;        // "done" | "failed"
  string error = 3;        // state=failed 时的错误文本
  RunResponse result = 4;  // state=done 时的执行结果
}
```

### 2.4 投递语义

| 行为 | 约定 |
| --- | --- |
| 投递模型 | 至少一次（at-least-once），durable + 队列组 |
| 成功 | 节点执行完且**结果成功发布**后才 `Ack` |
| 结果发布失败 | `Nak`，消息重投（可能重复执行，见去重） |
| 节点繁忙 | `ErrBusy` → `NakWithDelay(2s)`，稍后重投；不产生结果 |
| 坏消息 | protobuf 解码失败 → `Term`（永久丢弃，不重投） |
| 最大投递 | `Nats.MaxDeliver`（默认 5） |
| 并发/背压 | `MaxAckPending = Nats.Concurrency`（默认 `Sandbox.MaxConcurrent`） |
| 重复执行 | 平台带 `Nats-Msg-Id` 头启用 JetStream 去重（推荐用业务任务号） |

`TaskResult.state` 语义：

- `done`：执行流水线**跑完了**，业务结果看 `result.status`（`Accepted` / `TimeLimitExceeded` / …，见 §3.6）。编译失败、运行超限等都属于 `done`。
- `failed`：节点内部错误（非繁忙）。`result` 为空，`error` 给原因。

### 2.5 发布 / 订阅示例（Go）

```go
package main

import (
    "fmt"
    "time"

    "github.com/jiangbyte/light-sandbox/pb"
    "github.com/nats-io/nats.go"
    "google.golang.org/protobuf/proto"
)

func main() {
    nc, _ := nats.Connect("nats://admin:infra123!@127.0.0.1:4222")
    defer nc.Close()
    js, _ := nc.JetStream()

    // 1) 先订阅结果
    sub, _ := nc.SubscribeSync("sandbox.tasks.result")
    defer sub.Unsubscribe()

    // 2) 发布任务
    submit := &pb.TaskSubmit{
        TaskId: "biz-task-1001", // 建议显式给，便于幂等追踪
        Request: &pb.RunRequest{
            Language: "c",
            Files: []*pb.FileContent{{
                Path:    "main.c",
                Content: []byte("#include <stdio.h>\nint main(){int a,b;scanf(\"%d %d\",&a,&b);printf(\"%d\\n\",a+b);}"),
            }},
            Steps: []*pb.Step{
                {Name: "compile", Command: []string{"gcc", "-O2", "main.c", "-o", "main"}},
                {Name: "run", Command: []string{"./main"}},
            },
            Stdin:     "40 2\n",
            Artifacts: []string{"main"},
            Limits:    &pb.Limits{CpuMs: 2000, ClockMs: 5000, MemoryKb: 262144, OutputKb: 1024, Proc: 16},
        },
    }
    data, _ := proto.Marshal(submit)
    js.Publish("sandbox.tasks.submit", data, nats.MsgId(submit.TaskId)) // MsgId 开启去重

    // 3) 收结果
    msg, err := sub.NextMsg(30 * time.Second)
    if err != nil { panic(err) }
    var res pb.TaskResult
    _ = proto.Unmarshal(msg.Data, &res)
    fmt.Printf("task=%s state=%s status=%s\n", res.TaskId, res.State, res.Result.GetStatus())
}
```

> 平台侧通常按 `task_id` 路由结果；若并发很多任务，建议用 `nc.QueueSubscribe` 或按任务号分 subject 消费。

---

## 3. 执行契约（RunRequest / RunResponse）

### 3.1 RunRequest

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `language` | string | 否 | 仅作编译缓存命名空间，不解析工具链 |
| `files` | `FileContent[]` | 否 | 写入沙箱工作目录的文件 |
| `steps` | `Step[]` | 是 | 执行步骤；**最后一步为运行**，前面为编译 |
| `artifacts` | string[] | 否 | 编译成功后写入缓存的相对路径；空则不缓存 |
| `stdin` | string | 否 | 单测标准输入（无 `test_case_dir` 时） |
| `env` | string[] | 否 | 请求级环境变量，与步骤 `env` 合并 |
| `limits` | `Limits` | 否 | **仅运行步**限额；编译步用服务端 `CompileLimits` |
| `test_case_dir` | string | 否 | 多测目录，相对 `TestCaseRoot` |
| `stop_on_fail` | bool | 否 | 多测遇非 `Accepted` 是否停止后续测点 |

#### FileContent

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `path` | string | 相对工作目录的路径 |
| `content` | bytes | 文件内容 |

#### Step

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `name` | string | 缺省时编译步为 `compile`，运行步为 `run` |
| `command` | string[] | argv；`command[0]` 会 `LookPath`（`./` 或含 `/` 不解析） |
| `env` | string[] | 该步附加环境变量 |

#### Limits

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `cpu_ms` | int64 | CPU 时间上限（毫秒） |
| `clock_ms` | int64 | 墙钟上限（毫秒） |
| `memory_kb` | int64 | 内存上限（KiB） |
| `stack_kb` | int64 | 栈上限（KiB） |
| `output_kb` | int64 | stdout+stderr 捕获上限（KiB） |
| `proc` | int64 | 进程数上限 |
| `network` | bool | 运行步是否允许网络（编译步始终禁网） |
| `file_size_kb` | int64 | 单文件大小上限（KiB） |

> 字段为 `0` / 省略时使用服务端 `Sandbox.DefaultLimits`。编译步**不使用**请求 `limits`，统一用 `Sandbox.CompileLimits`（默认更宽：60s CPU / 120s 墙钟 / 1GiB / 256 进程），避免过紧的题限卡死 `gcc`/`go build`。

### 3.2 单测 vs 多测

| 模式 | 触发 | 输入 | 输出 |
| --- | --- | --- | --- |
| 单测 | 仅 `stdin` | 请求内 `stdin` 字符串 | 结果内联在 `steps[last].cases`（1 条），stdout 平铺 |
| 多测 | `test_case_dir` 非空 | NFS 共享测点目录 | 明细落 `OutputRoot`，结果只回汇总 |

多测不会在消息里展开上千条明细，平台按 `output_dir` / `cases_file` 去共享盘读取。

### 3.3 编译缓存

`steps` 除最后一步外为编译步；若声明了 `artifacts`，节点按 `(language, 编译命令, 源文件哈希)` 复用产物：

- 命中：编译步直接返回 `cached=true`、`status=Accepted`、计量全 0，跳过真实编译。
- 缓存目录由 `Sandbox.CompileCache.Dir` 指定；多节点部署指向 NFS 即可跨节点命中。

### 3.4 多测目录格式

运维（或平台）把测点放到 `Sandbox.TestCaseRoot`（NFS 共享，默认 `WorkDir/cases`），请求只传相对目录：

```text
TestCaseRoot/contest-a/p100/
  info.json   # 可选
  1.in
  2.in
```

- 有 `info.json`：`{"cases":[{"id":"1","input":"1.in"},...]}`，按声明顺序执行。
- 无：扫描 `{数字}.in` 与其余 `*.in`，数字序优先、再按名字序；测点 `id` 为去后缀文件名。
- 上限：`Sandbox.MaxTestCases`（默认 2048）。

### 3.5 RunResponse

```text
RunResponse: status, message, steps[],
             case_count?, case_finished?, cases_file?, output_dir?   # 仅多测
StepResult:  index, name, cached, + ExecResult 同名字段平铺, cases[]
ExecResult:  id, status, exit_code, signal, time_ms, wall_time_ms,
             memory_kb, stdout, stderr, message, oom_killed
```

| 场景 | `steps[last]` 平铺计量 | `cases` | 其它 |
| --- | --- | --- | --- |
| 编译 / 非最后一步 | 该次执行实测 | 恒 `[]` | |
| 编译缓存命中 | 全 0，`status=Accepted`，`cached=true` | `[]` | |
| 单测 | 该次运行实测 | **固定 1 条** | `stdout`/`stderr` 平铺 |
| 多测 | 各点汇总（CPU/内存峰值、墙钟求和） | **恒 `[]`** | 读 `cases_file` / `output_dir` |

`ExecResult` 字段：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | string | 测点 ID；step 平铺处为空串 |
| `status` | string | 见 §3.6 |
| `exit_code` | int | 进程退出码 |
| `signal` | int | 终止信号（若有） |
| `time_ms` | int64 | CPU 时间（ms） |
| `wall_time_ms` | int64 | 墙钟时间（ms） |
| `memory_kb` | int64 | 峰值内存（KiB） |
| `stdout` / `stderr` | string | 输出（多测时为空，明细在文件） |
| `message` | string | 补充说明（如「编译失败」） |
| `oom_killed` | bool | 是否被 cgroup OOM 杀 |

### 3.6 status 枚举

| 值 | 含义 |
| --- | --- |
| `Accepted` | 正常结束（exit 0，未超限） |
| `TimeLimitExceeded` | CPU 或墙钟超时 |
| `MemoryLimitExceeded` | 内存超限 / OOM |
| `OutputLimitExceeded` | 输出超限 |
| `NonZeroExit` | 非零退出 |
| `Signalled` | 被信号终止 |
| `DangerousSyscall` | seccomp 拦截危险调用 |
| `FileError` | 文件/路径类错误 |
| `InternalError` | 内部错误 |

> 沙箱**不做判题**：对错由业务根据落盘 stdout / status 自行判定。

---

## 4. 结果落盘（NFS 共享）

多测结果写入 `Sandbox.OutputRoot`（默认 `WorkDir/outputs`，集群部署指向 NFS）：

```text
OutputRoot/run-7f3a2c2d/          # output_dir（相对 OutputRoot）
  cases.jsonl                     # 每行一个测点的计量（含 stdout_file / stderr_file）
  1.stdout
  1.stderr
  2.stdout
  2.stderr
```

- `RunResponse.output_dir` = `run-7f3a2c2d`（相对 `OutputRoot`）
- `RunResponse.cases_file` = `run-7f3a2c2d/cases.jsonl`（相对 `OutputRoot`）
- 平台可直接在共享盘读取，不关心是哪个节点执行的。

`cases.jsonl` 每行字段：`id, status, exit_code, signal, time_ms, wall_time_ms, memory_kb, stdout_file, stderr_file, message, oom_killed`。

---

## 5. etcd 服务发现

### 5.1 Key / Value

- key：`<EtcdRegistry.Prefix>/<NodeID>`，默认前缀 `/light-sandbox/nodes`
- lease TTL：`EtcdRegistry.LeaseTTLSeconds`（默认 15s），每 `TTL/3` 刷新一次负载字段
- 节点崩溃：key 随 lease 过期自动消失；优雅停机 `Revoke` 立即删除

```json
{
  "schema_version": 1,
  "node_id": "worker-3f9a1b2c",
  "kernel": "linux",
  "http_addr": "10.0.0.3:8888",
  "grpc_addr": "10.0.0.3:8889",
  "capabilities": ["gcc", "g++", "go"],
  "in_flight": 2,
  "max_concurrent": 8,
  "healthy": true,
  "started_at": "2026-12-12T10:00:00Z"
}
```

| 字段 | 说明 |
| --- | --- |
| `schema_version` | 当前为 1；不兼容变更时递增 |
| `node_id` | 节点 ID（配置或 hostname+随机后缀） |
| `http_addr` / `grpc_addr` | 注册地址；`Host` 为通配时自动探测本机出口 IP |
| `capabilities` | 本机可用的工具链 |
| `in_flight` / `max_concurrent` | 当前负载，用于平台侧负载均衡 |
| `healthy` | 节点健康（与 `/health` 同源） |

### 5.2 发现示例（Go）

```go
cli, _ := clientv3.New(clientv3.Config{
    Endpoints: []string{"127.0.0.1:2379"},
    Username:  "root",
    Password:  "infra123!",
})
defer cli.Close()

resp, _ := cli.Get(context.Background(), "/light-sandbox/nodes/", clientv3.WithPrefix())
for _, kv := range resp.Kvs {
    var info map[string]any
    _ = json.Unmarshal(kv.Value, &info)
    fmt.Printf("%s -> %v\n", kv.Key, info["http_addr"])
}

// 持续发现：watch 前缀
watch := cli.Watch(context.Background(), "/light-sandbox/nodes/", clientv3.WithPrefix())
for w := range watch {
    for _, ev := range w.Events {
        fmt.Printf("event %s %s %s\n", ev.Type, ev.Kv.Key, ev.Kv.Value)
    }
}
```

---

## 6. HTTP / gRPC 健康检查

| 协议 | 请求 | 说明 |
| --- | --- | --- |
| HTTP | `GET /api/v1/health` | `{code, message, data}` 包络，`data.ok` 为可用性 |
| gRPC | `sandbox.Sandbox/Health` | 返回 `HealthResponse` |

`data` 字段：`ok, cgroup, cgroup_version, cgroup_root, pool_size, max_concurrent, in_flight, seccomp, cache_enabled, cache_hits, cache_misses`。

执行入口已全部迁移到 NATS；HTTP/gRPC 其他接口不再提供。

---

## 7. 版本演进

- `TaskResult` / etcd value 均含 `schema_version`（etcd）与 proto 字段号；新增字段保持向后兼容，删除/改语义时递增版本。
- 平台侧生成的 protobuf 建议与节点发布版本对齐；未知字段在 proto3 下会被忽略。
- 队列参数（consumer 的 `MaxAckPending` / `AckWait` / `MaxDeliver`）在节点启动时按当前配置对既有 durable 消费者自动对账，变更配置重启即可生效。

---

## 8. 完整协议定义

见 [`pb/sandbox.proto`](../pb/sandbox.proto)：

```proto
syntax = "proto3";
package sandbox;
option go_package = "./pb";

message Limits { int64 cpu_ms=1; int64 clock_ms=2; int64 memory_kb=3; int64 stack_kb=4;
                 int64 output_kb=5; int64 proc=6; bool network=7; int64 file_size_kb=8; }
message FileContent { string path=1; bytes content=2; }
message Step { string name=1; repeated string command=2; repeated string env=3; }
message ExecResult { string id=1; string status=2; int32 exit_code=3; int32 signal=4;
                     int64 time_ms=5; int64 wall_time_ms=6; int64 memory_kb=7;
                     string stdout=8; string stderr=9; string message=10; bool oom_killed=11; }
message StepResult { int32 index=1; string name=2; bool cached=3; string status=4;
                     int32 exit_code=5; int32 signal=6; int64 time_ms=7; int64 wall_time_ms=8;
                     int64 memory_kb=9; string stdout=10; string stderr=11; string message=12;
                     bool oom_killed=13; repeated ExecResult cases=14; }
message RunRequest { string language=1; repeated FileContent files=2; repeated Step steps=3;
                     repeated string artifacts=4; string stdin=5; repeated string env=6;
                     Limits limits=7; string test_case_dir=8; bool stop_on_fail=9; }
message RunResponse { string status=1; string message=2; repeated StepResult steps=3;
                      int32 case_count=4; int32 case_finished=5; string cases_file=6; string output_dir=7; }
message TaskSubmit { string task_id=1; RunRequest request=2; }
message TaskResult { string task_id=1; string state=2; string error=3; RunResponse result=4; }
message HealthRequest {}
message HealthResponse { bool ok=1; bool cgroup=2; string cgroup_version=3; string cgroup_root=4;
                         int32 pool_size=5; int32 max_concurrent=6; int64 in_flight=7; bool seccomp=8; }
service Sandbox { rpc Health(HealthRequest) returns (HealthResponse); }
```

---

## 9. 对接排查清单

| 现象 | 排查 |
| --- | --- |
| 任务发出后无结果 | 确认 `SubmitSubject` 一致、stream 已建（`nats stream ls`）、节点日志出现 `nats worker 已就绪` |
| 结果重复 | 平台未带 `Nats-Msg-Id`；at-least-once 语义下需业务侧幂等 |
| `state=failed` | 节点内部错误，看 `error`；繁忙不会产生 `failed`（会延迟重投） |
| 一直重投后丢失 | 超过 `Nats.MaxDeliver`；检查节点是否持续 `ErrBusy` 或结果发布失败 |
| etcd 看不到节点 | 确认 `EtcdRegistry.Endpoints` 与鉴权；节点崩溃后 key 随 lease 过期是预期 |
| 多测结果读不到 | 确认 `TestCaseRoot` / `OutputRoot` 在多节点共享（NFS），且按 `output_dir` 相对路径读取 |
