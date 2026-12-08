# eflow

eflow 是工单流程编排服务，负责工单创建、审批流实例流转、自动化任务触发、消息通知模板同步，以及历史数据迁移。项目基于 Go、Gin、GORM、easy-workflow、Kafka、Etcd 和 gRPC 构建，并与 eiam、ecmdb、etask、ealert/enotify 等服务协同工作。

## 功能概览

- 工单模板、工单实例、流程定义和流程实例管理
- 基于 easy-workflow 的审批流驱动和节点事件处理
- 自动化节点任务创建、重试、定时触发和执行结果同步
- 通过 etask 下发脚本任务，支持 Kafka 和 gRPC 执行模式

## 技术栈

- Go 1.26
- Gin / ginx
- GORM / MySQL
- Redis
- Kafka
- Etcd
- gRPC / Protobuf
- Wire
- Cobra / Viper
- easy-workflow

## 目录结构

```text
.
├── api/                  # protobuf 定义和生成代码
├── cmd/                  # Cobra 子命令：server、migrate、sync
├── config/               # 本地配置文件
├── deploy/               # 部署示例
├── internal/
│   ├── client/           # 外部服务 gRPC/HTTP 客户端
│   ├── domain/           # 领域对象
│   ├── event/            # 流程、工单、任务事件定义
│   ├── repository/       # 仓储和 DAO
│   ├── service/          # 核心业务服务
│   └── web/              # HTTP handler
├── ioc/                  # Wire 依赖注入
├── migrations/           # 数据库迁移脚本
├── pkg/                  # 通用工具包（含对外接入用 gRPC SDK：pkg/sdk）
├── main.go               # CLI 入口
└── README.md
```

## 环境依赖

运行服务前需要准备：

- MySQL，用于 eflow 主库和 easy-workflow 表
- Redis，用于缓存和运行时协作
- Kafka，用于部分自动化任务下发
- Etcd，用于 gRPC 服务发现
- eiam，用于认证、租户和用户信息
- etask，用于自动化脚本调度和执行
- ecmdb、ealert/enotify，按实际业务场景配置

## 配置

默认配置文件路径为 `config/config.yaml`，也可以通过 `--config` 指定。

```bash
go run main.go server --config=config/config.yaml
```

核心配置项：

```yaml
log:
  debug: true

web:
  host: "0.0.0.0"
  port: 8005

mysql:
  dsn: "<user>:<password>@tcp(<host>:3306)/ticket?charset=utf8mb4&parseTime=True&loc=Local"

redis:
  addr: "<host>:6379"
  password: "<password>"
  db: 0

kafka:
  network: tcp
  addresses:
    - "<host>:9092"

etcd:
  endpoints:
    - "<host>:2379"

encryption:
  version: "V1"
  key: "<shared-secret-key>"

grpc:
  client:
    eiam:
      name: "eiam"
      auth_token: "<token>"
    ecmdb:
      name: "ecmdb"
      auth_token: "<token>"
    etask:
      name: "scheduler"
      auth_token: "<token>"
```

注意：

- `encryption.key` 需要和历史敏感数据的加密 key 保持一致，否则迁移后的密文变量无法正确解密。
- `encryption.version` 当前用于兼容旧格式密文，迁移旧数据时通常使用 `V1`。
- 不要把真实密码、飞书/企微密钥、数据库 DSN 提交到公共仓库。

## 本地运行

安装依赖并启动：

```bash
go mod download
go run main.go server --config=config/config.yaml
```

也可以使用 Makefile：

```bash
make run
```

服务启动后会：

- 初始化 IOC 容器
- 注册 easy-workflow 事件处理器
- 启动后台任务
- 启动 HTTP/gRPC 等 server

## 常用命令

```bash
# 启动服务
go run main.go server --config=config/config.yaml

# 编译检查
go build ./...

# 运行测试
go test ./...

# 生成 Wire 依赖注入代码
wire ./ioc/

# 生成 mock
go generate ./...

# 同步全局通知模板
go run main.go sync template --config=config/config.yaml
```

如果安装了 Task：

```bash
task run
task gen
task mock
```

## 数据迁移

迁移命令：

```bash
go run main.go migrate --config=config/config.yaml
```

强制重新执行迁移：

```bash
go run main.go migrate --config=config/config.yaml --force
```

迁移配置位于 `migration` 节点：

```yaml
migration:
  source:
    mongo:
      dsn: "<mongo-dsn>"
      database: "<mongo-db>"
    mysql:
      dsn: "<source-mysql-dsn>"
  batch_size: 100
  timeout: "10m"
  auto_migrate: true
  reset_auto_increment: true
  truncate: false
  dry_run: false
```

迁移会执行：

- 旧数据复制和结构转换
- 将当前目标 MySQL 中持续运行过的旧 `task` 表安全拆分为 `automation_tasks` 和 `automation_task_attempts`
- 自动建表
- easy-workflow 引擎表初始化
- process instance 自增 ID 同步
- 任务、工作流、实例流程中的 codebook 关联修复

建议先设置 `dry_run: true` 验证迁移流程，再对目标库执行正式迁移。

旧 `task` 表是早期 Mongo 迁移的落库结果，并且旧版本运行期间仍会持续写入。二次拆表迁移直接读取
当前 `mysql.dsn`，不会重新从 Mongo 或 `migration.source.mysql.dsn` 生成任务。
该步骤使用独立迁移记录 `automation_task_v2_mysql`，不会受到早期 Mongo Task 迁移记录影响。

旧自动化任务迁移遵循安全模式：成功任务保留结果并标记为已推进，其他状态统一迁移为阻塞，
不会在新服务启动后自动续跑。旧 `external_id` 是 etask Task ID，不会被错误地当作新 execution ID。
历史节点名称统一显示为“自动化任务”，不再跨表追溯流程快照。缺少工单、流程实例或节点 ID 的脏数据
会保留在旧表并跳过，迁移汇总会输出数量和样例；重复业务键只保留已迁移的一条，不会覆盖已有记录。
正式迁移前应停止仍会写入旧 `task` 表的 eflow 服务。迁移器会检查任务 ID 和更新时间水位，
检测到迁移期间仍有新增或更新时不会写入完成记录；停服后可直接幂等重跑。
对已经运行并产生新数据的 MySQL 执行二次拆表时，必须保持 `truncate: false`，避免清空其他已迁移业务表。
迁移完成后请保留旧 `task` 表至少一个发布周期。

## 自动化任务变量

eflow 创建或重试自动化任务时，只在 Attempt 中保存业务输入快照。Runner 默认变量和敏感变量由
etask 在正式提交时统一合并，eflow 不再保存脚本源码、执行目标或变量明文。

相关链路：

- `internal/service/task/preparation.go`：组装业务输入并选择 Runner
- `internal/client/etask/submission.go`：通过统一 Scheduler 协议幂等提交执行
- `internal/repository/dao/task_attempt.go`：保存每次执行输入和外部 execution 引用

敏感变量由 etask 管理，eflow 不允许通过任务变量接口新增或覆盖敏感变量明文。

## 自动化任务强制终止

管理后台可调用 `POST /api/task/terminate` 强制终止自动化任务，请求体包含任务 `id` 和不超过
500 字的 `reason`。eflow 会先将任务置为 `CANCELLED`，再通过 etask Scheduler RPC 持久化取消
意图；提交阶段尚未取得 execution ID 时直接使用原 request ID，不会为了终止而重新创建 execution。

`CANCELLED` 是当前 Attempt 的终态，后台恢复任务不会自动重试；管理员可人工重试，eflow 会先按
原 execution ID 或 request ID 幂等确认取消意图已持久化，再创建新的 Attempt。任务与当前 Attempt
在同一事务中终止，晚到的 etask 成功或失败事件不能覆盖终止状态。撤回补偿任务不允许强制终止，
否则工单会永久停留在 `WITHDRAWING`。

## 自动化任务撤回补偿

普通自动化任务在流程撤回时默认取消。产生外部资源的节点只需要通过
`compensation_node_id` 关联一个补偿动作，例如授权节点关联权限回收节点：

```json
{
  "name": "权限授权",
  "compensation_node_id": "permission-revoke"
}
```

补偿节点仍然按正常流程配置自己的计划时间，不需要额外声明撤回策略：

```json
{
  "name": "权限回收",
  "schedule": {
    "type": "delay",
    "source": {"type": "template_field", "field": "quantity"},
    "unit": "hour"
  }
}
```

只有源动作执行成功后，撤回才会创建或加速对应补偿任务。补偿执行期间工单保持 `WITHDRAWING`，
全部补偿成功后才进入 `WITHDRAW`。未配置补偿动作的等待、失败或阻塞任务会被取消；普通自动化任务
已经进入提交或运行状态时，撤回入口仍会拒绝操作；人工强制终止与流程撤回补偿是两套独立语义，
不会由撤回请求隐式跳过正在执行的外部动作。

## 外部系统集成（gRPC SDK）

对外契约在 `api/proto/eflow/ticket/v1`，`pkg/sdk` 是它之上的接入门面。SDK 不自建连接与鉴权机制，
而是复用 etask 的 `pkg/grpc` 客户端形态：租户与 JWT 签发都已在既有拦截器管道里完成，接入方不必再拼 dial 选项。

### 建连

最推荐在内部微服务中直接复用项目已通过 `etask/pkg/grpc`（或 `etask/pkg/grpc/pool`）建好的连接，让连接治理与生命周期继续留在调用方自己的 `ioc` 中：

```go
// 方式一（最推荐）：直接复用 etask 建好的 *grpc.ClientConn
cc, err := grpcpkg.NewClientConn(
	reg,
	grpcpkg.WithServiceName(sdk.ServiceName),
	grpcpkg.WithClientJWTAuth(cfg.AuthToken),
)
client := sdk.NewClient(cc, sdk.WithEIAMService(eiamConn, "headscale"))

// 或配合 etask/pkg/grpc/pool 连接池使用
clients := pool.NewClients(reg, 5*time.Second, cfg.AuthToken, func(cc *grpc.ClientConn) sdk.IClient {
	return sdk.NewClient(cc, sdk.WithEIAMService(eiamConn, "headscale"))
})
client := clients.Get(sdk.ServiceName)
```

对于独立脚本或尚未统一初始化连接的轻量服务，SDK 也提供了开箱即用的便捷入口（使用结束后需调用 `client.Close()`）：

```go
// 方式二：传入 etask 标准 ClientConfig + registry.Registry
client, err := sdk.NewClientWithConfig(reg, cfg, sdk.WithBizID(bizID))
defer client.Close()

// 方式三：共用同一个 *clientv3.Client（etcd），无需手动包装 registry
client, err := sdk.NewClientWithEtcd(etcdClient, cfg, sdk.WithBizID(bizID))
defer client.Close()
```

完整对接示例见 [pkg/sdk/example](pkg/sdk/example)。

### 租户

SDK 不另造租户参数，直接读上下文里的既有约定：

```go
ctx := sdk.WithTenant(ctx, 7)
```

缺租户的请求在触达业务逻辑前就被拒绝（`MISSING_TENANT`）。原因是底层多租户插件对缺租户的 INSERT 静默放行
（写成 `tenant_id=0`），对 SELECT 才 fail-closed——不拦的话脏数据要等到下一次查询才暴露，且日志无从定位。

### 建单：用模板 key 替代自增 ID

模板 `key` 是租户内唯一的业务寻址键。跨环境不稳定的自增 ID 只作为存量兼容路径保留。

```go
res, err := client.Submit(ctx, sdk.SubmitInput{
	Template: sdk.ByTemplateKey("ecs-apply"),
	Key:      "alert:cpu-high:20261204",
	CreateBy: "zhangsan",
	Provide:  sdk.ProvideAlert,
	Data:     map[string]any{"host_name": "web-01", "cpu": 4},
})
```

- `Data` 是普通 map，`structpb` 的构造与还原都在 SDK 内部完成，调用方无需直接引入 `ticketv1`。
- 客户端的业务来源和稳定业务单号 `Key` 共同标识工单。同租户下重复提交普通工单会返回原工单，告警继续合并到活跃工单。
- 已接入 EIAM 的调用方使用 `sdk.WithEIAMService(conn, "注册服务码")`，由 SDK 通过 EIAM gRPC 解析。未接入 EIAM 的调用方使用 `sdk.WithBizID(id)`，ID 由 EFlow 管理方分配，避免与其他来源共用。代理多个业务来源时，为各来源分别创建客户端。
- 普通工单重试时应复用同一业务单号。工单本身的数字 ID 用作本地工单及缺失单号的历史记录回填。
- 建单成功后先保存 `res.ID`。`res.ProcessInstanceKey` 为空时，用 `Inspect` 确认流程仍在启动还是已失败。建单超时时可用 `ByBizKey` 核对是否已落库。
- 工单客户端统一使用 `Submit` 和 `Inspect`。已部署的 `CreateTicket` 调用方需随服务升级迁移。

### 查单

```go
ticket, err := client.Inspect(ctx, sdk.ByTicketID(res.ID))
if err == nil && !ticket.IsTerminal() {
	// ticket.PendingSteps 里是当前卡住的人工节点
}
```

寻址支持 `ByTicketID(id)` 与 `ByBizKey(bizID, key)`。业务单号以来源为作用域，也可使用 `ByKey(key)` 复用客户端配置的业务来源。

`CreateBy` 是原始账号（供回填调用方自身的用户体系），`CreateByName` 只是展示文案，两者刻意分列。

### Headscale 自动化身份

EFlow 执行自动化节点时，根据工单 `CreateBy` 向 EIAM 查询发起人，并注入 JSON 字符串 `user_info`。已绑定飞书联合身份的用户可读取 `lark_union_id`。EIAM 需要部署支持该字段的版本，存量只绑定了飞书 `user_id` 的账号需要补齐飞书联合身份。

员工自己提交的授权工单，脚本可将 `user_info.lark_union_id` 用于定位以飞书联合身份登录的 Headscale 账号。缺少该字段时应停止授权并提示补齐绑定。Headscale 后台用服务账号发起的节点准入工单，应按节点数据中的 `node_id` 和 `username` 定位授权对象。

### 错误处理

服务端把 `internal/errs` 的 HTTP 语义码映射成 gRPC 标准码，并把业务 Reason 写入 `ErrorInfo` 一并回传：

| 场景 | code | reason |
| --- | --- | --- |
| 缺租户上下文 | `Unauthenticated` | `MISSING_TENANT` |
| 字段校验失败 | `InvalidArgument` | `INVALID_PARAMETER` |
| 模板不存在 | `NotFound` | `TEMPLATE_NOT_FOUND` |
| 模板未绑定流程 | `InvalidArgument` | `TEMPLATE_WORKFLOW_UNBOUND` |
| 模板 ID 与 key 同时给 | `InvalidArgument` | `TEMPLATE_ADDRESSING_AMBIGUOUS` |
| 工单不存在 | `NotFound` | `TICKET_NOT_FOUND` |
| 只给 key 查单 | `InvalidArgument` | `TICKET_ADDRESSING_INCOMPLETE` |
| 并发写冲突 | `Aborted` | 查询操作结果后判断是否重试 |

HTTP 409 映射为 `FailedPrecondition` 而非 Google 建议的 `ALREADY_EXISTS`：eflow 的 409 表达的是
状态机前置条件不满足（如工单已终结），不是"实体已存在"。

判定方式二选一，都不要匹配文案——文案是最好改的部分，改了分支就静默失效：

```go
if errors.Is(err, sdk.ErrTemplateNotFound) { ... }
if sdk.IsReason(err, sdk.ReasonTemplateWorkflowUnbound) { ... }
if sdk.IsRetryable(err) { ... } // 仅 Unavailable / ResourceExhausted / DeadlineExceeded / Aborted
```

映射表单点维护于 `internal/grpc/status.go`，客户端解析在 `pkg/sdk/errors.go`，
两端由 `pkg/sdk/client_test.go` 的 bufconn 用例做往返校验。

## 部署

`deploy/docker-compose.yaml` 提供了容器部署示例：

```bash
docker compose -f deploy/docker-compose.yaml up -d
```

部署时通常需要挂载生产配置：

```yaml
volumes:
  - ./prod.yaml:/app/config/config.yaml
```

请确认容器所在网络可以访问 MySQL、Redis、Kafka、Etcd 和依赖的内部服务。
