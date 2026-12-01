# 平台实时通知服务

`saas-notification` 是独立部署的 Rust Socket.IO 服务，向平台宿主提示收件箱中新产生的持久通知。平台 HTTP API 负责发布、收件箱查询、已读和删除，PostgreSQL 中的通知记录是事实来源；本服务读取通知并验证当前会话后发送实时事件。

qiankun 负责前端宿主与微应用的生命周期。本仓库没有前端入口，也不实现微应用 loader、iframe 或 SDK bridge；采用 qiankun 后，通知仍通过独立网络服务工作。微应用使用 [SDK 3.0.0](../saas-micro-app-sdk/README.md)向平台发布通知，宿主建立 Socket.IO 连接接收提示。

宿主在业务身份切换开始时同步断开旧连接，其他标签页也收到冻结提示；切换完成后以新平台来源重新订阅。服务继续按精确 session、成员类型和代际在线复验，不在同一连接上改绑身份。同账号客户关系不能接收员工通知，单独的账号 SSO 也不构成通知授权。外部 canonical USER 的业务后端发布使用平台[私有发布与原结果恢复入口](../saas-plateform/backend/docs/private-service-interfaces.md#通知)，不会把 OAuth token 传入当前 Socket.IO authenticate 或转为虚构内部会话。本服务不承担发布补偿。

## 阅读入口

| 任务 | 文档 / 文件 |
| --- | --- |
| 本地启动、环境选项、检查和联调 | [开发指南](#通知服务开发指南) |
| 镜像、数据库权限、网关和生产运维 | [部署指南](#通知服务部署指南) |
| 环境变量示例 | [config.env.example](config.env.example) |
| 当前 Rust 与依赖版本 | [rust-toolchain.toml](rust-toolchain.toml)、[Cargo.toml](Cargo.toml)、[Cargo.lock](Cargo.lock) |
| CI 真实检查命令 | [.github/workflows/ci.yml](.github/workflows/ci.yml) |

`PLATFORM_API_BASE_URL` 指向已配置的私有 HTTPS listener，必须允许准确的 `/api/internal/notifications/context-proof`，通过 CA 和主机名校验证书；它不能指向拒绝私有路径的浏览器公开网关。部署责任人须核对实际监听地址／端口、网络访问范围和 CA 挂载。示例 private 域名不表示该入口已存在；缺少这些事实时，发布前置仍未满足。

## 数据与认证流程

1. 平台把 APP 或 SYSTEM 通知持久化到收件箱，提交数据库提示。
2. 服务 `LISTEN new_notification`，仅接受版本为 `1`、精确包含八个字段的私有提示；按账号、租户、组织、具体收件成员、成员类型及身份版本分区进入有界队列。
3. 浏览器连接默认 `/socket.io/`、namespace `/`，在认证等待期内发送一次 `authenticate`，内容严格为 `{ token }`。
4. 服务使用该平台会话令牌调用 `GET /api/internal/notifications/context-proof`，消费平台返回的严格十一字段私有证明。证明绑定用户、租户、组织、session、具体成员、成员类型、身份版本、账号版本和期限；浏览器不能提交这些身份字段。
5. 首次成功后发送 `authenticated`，公开数据仍为 Notification 1 的五个字段：`contractVersion`、`userId`、`tenantId`、`organizationId`、`expiresAt`。
6. 投递每条通知前读取持久行，核对 `recipient_membership_id`、`recipient_member_type`、`recipient_identity_version`，并携带 `notificationId` 向内部证明接口再次检查可见性。只有收件成员、身份代际和当前连接证明全部一致且未过期的连接收到 `notification` 事件。

服务周期性复验会话，不能在同一连接上改绑用户、租户、组织、session、成员、类型或身份版本；账号版本改变也使原连接失效，首次绑定的期限不会被延长。重复认证、非法认证、到期、会话失效、证明改绑，以及首次或周期校验失败都会使连接断开；连接被拒绝时可发送 `unauthorized`。逐条投递遇到权限拒绝、权威不可用或非法证明时拒绝本条通知，不使用缓存授权；连接仍受后续周期复验约束。客户端需在取得新的有效上下文后建立新连接。

内部证明与 LISTEN 提示的完整字段、版本和整数边界见[开发指南](#通知服务开发指南)。它们属于服务端私有协议，不扩展浏览器的 `{ token }` 输入、五字段 `authenticated` 或十二字段 `notification` 公共载荷。`accountVersion` 仅用于连接证明，不进入提示或调度分区。

平台上下文、数据库提示和公开通知中的 UUID 身份只接受标准带连字符的 UUID v7 与 RFC variant。请求只复用单个有效的 v7 `X-Request-Id`；缺失、旧版本、非法或重复 header 均重发新的 v7 请求 ID。LISTEN 重连抖动使用独立 CSPRNG 字节，不从 UUID 时间前缀取随机值。该版本需与 v7 数据重建和平台发布协调切换，不能直接对仍含 v4 身份的源库宣称兼容。

实时数据只包含允许公开的通知字段，不含已读状态、持久化来源标识、session 或私有成员证明。通知行的 `applicationId`、`publicationId` 在 APP 消息中同时存在，在 SYSTEM 消息中同时为空。旧 LEGACY 行和缺少 recipient 证明的 NULL 行仅保留归档，不按当前成员补绑，也不进入此投递路径。旧四字段提示被拒绝。首版客户通知保持关闭，默认广播仅面向有效员工；同账号同组织的客户关系不能继承员工通知。

## 恢复与运行边界

服务不签发或刷新令牌、不持有平台 JWT 签名密钥、不写收件箱、不迁移平台数据库，也不建立独立用户库。它使用专用只读数据库账号，并通过平台 HTTP 校验实时授权。

实时提示可能因队列过载、网络故障或重启而丢失；它们没有持久重放保证。浏览器认证或重连成功后应通过平台 HTTP 重新读取列表、未读数及偏好，按通知 ID 去重。`emit` 成功与相关指标只表示传输层接受发送，不表示用户已经收到或阅读，不能通过重新发布业务通知来补偿丢失提示。

## 健康与指标

| 端点 | 含义 |
| --- | --- |
| `GET /health/live` | 进程 HTTP 存活，返回 `UP` |
| `GET /health/ready`、`GET /health` | 数据库查询、LISTEN 和平台探针均健康时 200，否则 503；响应含三个检查状态 |
| `GET /metrics` | Prometheus 文本；必须提供独立的 `Authorization: Bearer <METRICS_TOKEN>`，否则 401 |

服务启动时先建立监听，依赖检查随后更新就绪状态；启动日志中的 `ready` 事件不等于所有依赖就绪。平台探针期待未携带会话令牌的内部 context-proof 请求返回 401；有效会话与通知权限仍需真实联调验证。

## 技术基线

工具链固定为 Rust `1.97.0`；Socket.IO 实现为 `socketioxide 0.18.7`，锁文件固定 `engineioxide 0.17.7`，平台使用 `socket.io-client 4.8.4`。服务对接通知协议 `1.0`，内部 DTO 和边界检查在 `src/protocol.rs`，没有引入平台业务实现依赖。

升级传输依赖、平台会话接口或通知结构时，重新验证 polling、WebSocket、传输升级、认证、撤权、连接销毁与 HTTP 恢复。日常文档变更可先运行格式检查和现有库测试；完整门禁及联调要求见开发指南。

## 通知服务开发指南

导航：[开发与启动](#环境准备与启动)｜[部署、运维与回退](#通知服务部署指南)

本服务为单一 Rust crate，二进制为 `saas-notification-ws`，库公开入口为 `run_from_env()`。`main.rs` 负责启动和退出码，配置、平台请求、数据库监听、调度和连接生命周期在独立模块中实现。

### 环境准备与启动

使用仓库固定的 Rust `1.97.0`。先启动 PostgreSQL 与平台 API，并完成平台通知表和 LISTEN 触发器迁移，再配置通知专用只读账号。权限说明见 [部署指南](#通知服务部署指南)。本服务不自动执行数据库迁移。

所有运行参数来自进程环境；程序不自动加载 `.env`、`config.env.example` 或平台配置文件。可用 IDE、进程管理器或 Docker 的 env-file 功能注入；将模板复制为 `.env` 后仍须由启动方式显式加载。

下面为 PowerShell 本地示例，数据库账号密码替换为自己配置的真实值。平台 API 默认开发地址为 3001，宿主 Vite 默认来源为 3000：

```powershell
$env:NOTIFICATION_ENV = 'development'
$env:DATABASE_URL = 'postgresql://notification_ws:REPLACE_PASSWORD@127.0.0.1:5432/saas_platform'
$env:PLATFORM_API_BASE_URL = 'http://127.0.0.1:3001'
$env:NOTIFICATION_ALLOWED_ORIGINS = 'http://127.0.0.1:3000'
$env:NOTIFICATION_HOST = '127.0.0.1'
$env:NOTIFICATION_PORT = '3003'
cargo run --locked --bin saas-notification-ws
```

密码中的 URL 保留字符需要编码。不要从平台终端整体继承包含 `JWT_SECRET` 的环境；程序检测到这个变量即拒绝启动。开发环境允许省略 `METRICS_TOKEN`，此时 `/metrics` 始终返回 401。

平台宿主的 Vite 配置已将 `/socket.io` 代理到 `http://127.0.0.1:3003`，保留 polling、POST 和 WS Upgrade。更改通知端口时，启动宿主前设置其 `NOTIFICATION_DEV_PROXY_TARGET`；更改宿主域名或端口时，同步更新通知服务的来源白名单。`localhost` 和 `127.0.0.1` 是不同来源。

### 配置规则

完整示例见 [config.env.example](config.env.example)，解析实现见 [src/config.rs](src/config.rs)。未知环境变量不会作为服务配置读取。

| 变量 | 默认 / 必填 | 约束 |
| --- | --- | --- |
| `DATABASE_URL` | 必填 | 具有 host 的 `postgres:` 或 `postgresql:` URL，使用通知只读账号 |
| `PLATFORM_API_BASE_URL` | 必填 | 精确平台 origin，不带路径、尾部斜线、query 或凭据 |
| `NOTIFICATION_ALLOWED_ORIGINS` | 必填 | 逗号分隔、最多 32 个精确 origin；去重；不接受 `*`、`null`、尾斜线或非规范写法 |
| `NOTIFICATION_ENV` | `development` | `production`、`development`、`test`；缺失时可回退 `NODE_ENV` |
| `NOTIFICATION_HOST` | `0.0.0.0` | IP 绑定地址，不接受主机名 |
| `NOTIFICATION_PORT` | `3003` | 生产 1–65535；开发/测试额外允许 0 用于临时端口 |
| `NOTIFICATION_SOCKET_PATH` | `/socket.io/` | 显式绝对路径，长度 3–128，必须以 `/` 结束，不含空段、`.`、`..` 或 query |
| `METRICS_TOKEN` | 生产必填 | 32–256 个 URL-safe 字符，拒绝占位符和明显低变化值；指标专用 |
| `NOTIFICATION_PLATFORM_CA_FILE` | 可选 | 启动时读取的 PEM CA 文件，非空且最多 1 MiB |

生产平台 origin 和允许来源均要求 HTTPS；开发/测试仅额外允许 `localhost`、`127.0.0.1`、`[::1]` 的 HTTP。白名单比较包含 scheme、host、port；重复或缺失 Origin 的 Socket.IO 请求也被拒绝。

平台 HTTP 客户端保留标准 TLS 主机名和证书链验证；额外 CA 通过文件加入信任根，不禁用验证。客户端不跟随重定向、不使用系统 HTTP 代理，平台校验响应限制为 4 KiB JSON。

所有计时值以毫秒计，整数不能带空格、符号或小数：

| 变量 | 默认 | 可配置范围 |
| --- | --- | --- |
| `NOTIFICATION_AUTH_TIMEOUT_MS` | 2000 | 100–10000；含排队等待的单次平台验证期限 |
| `NOTIFICATION_AUTH_RECHECK_MS` | 30000 | 1000–300000；周期复验基准，连接另有最多约 20% 相位偏移 |
| `NOTIFICATION_AUTH_WAIT_MS` | 10000 | 100–60000；等待首次认证的期限 |
| `NOTIFICATION_HEALTH_PROBE_MS` | 5000 | 1000–60000；依赖健康检查与 LISTEN 心跳 |
| `NOTIFICATION_DATABASE_RETRY_MS` | 1000 | 100–30000；LISTEN 重连基准，指数退避加抖动，最终最多 30 秒 |

内存和并发预算：

| 变量 | 默认 | 可配置范围 |
| --- | --- | --- |
| `NOTIFICATION_MAX_CONNECTIONS` | 256 | 1–4096，约束 Engine / namespace 连接准入 |
| `NOTIFICATION_MAX_PARTITIONS` | 128 | 1–4096，身份分区数量 |
| `NOTIFICATION_PER_PARTITION_QUEUE` | 32 | 1–4096，不大于总队列 |
| `NOTIFICATION_TOTAL_QUEUE` | 1000 | 1–65536，等待提示总量 |
| `NOTIFICATION_MAX_INFLIGHT` | 8 | 1–256，同时处理的分区数 |
| `NOTIFICATION_VALIDATION_CONCURRENCY` | 16 | 1–256，不大于最大连接数 |

分区键为 `userId / tenantId / organizationId / membershipId / memberType / identityVersion`，单分区按接收次序处理，跨分区可并行。同账号同组织的员工和客户，以及同成员的不同身份版本，均属于独立分区。`accountVersion` 只绑定连接证明，不进入提示或分区键。提示超预算会被丢弃并计入指标，持久通知继续通过 HTTP 可见。Socket.IO 接收 payload 和 WS 消息/帧当前各限 8 KiB，发送缓冲为 32 条。

### 内部证明与收件成员

服务以平台会话 Bearer 调用 `GET /api/internal/notifications/context-proof`。首次认证和周期复验读取当前上下文；逐条投递时额外传递 `notificationId`，由平台重新证明该通知对具体成员和身份版本可见。内部接口不签发或刷新令牌，通知服务也不持有签名密钥。

响应必须精确包含以下十一字段，缺失、额外字段、错误版本或非法值均拒绝，不能把旧公开 socket-context 响应当作内部证明：

| 字段 | 约束 |
| --- | --- |
| `proofVersion` | 字符串，精确为 `"1"` |
| `contractVersion` | 字符串，精确为 `"1.0"` |
| `userId` | 当前账号 UUID v7 |
| `tenantId` | 当前租户 UUID v7 |
| `organizationId` | 当前组织 UUID v7 |
| `sessionId` | 当前会话 UUID v7 |
| `expiresAt` | 尚未到期的 RFC 3339 时间 |
| `membershipId` | 当前具体成员 UUID v7 |
| `memberType` | 精确为 `EMPLOYEE` 或 `CUSTOMER`；能否进入通知由平台用途策略决定 |
| `identityVersion` | JSON 整数，位于有符号 i64 范围且至少为 1 |
| `accountVersion` | JSON 整数，位于有符号 i64 范围且至少为 0 |

所有 UUID 均使用规范带连字符的 v7 和 RFC variant。版本值不接受字符串、小数、负值或溢出整数。连接首次绑定完整证明，此后复验不得改绑账号、租户、组织、session、成员、成员类型、身份版本或账号版本，也不得延长首次期限。撤权、成员停用或替换、账号版本变化、期限耗尽及权威 HTTP 故障均使连接不能继续获得授权。

`new_notification` 的私有提示必须精确包含八字段：`hintVersion`、`id`、`userId`、`tenantId`、`organizationId`、`membershipId`、`memberType`、`identityVersion`。`hintVersion` 精确为字符串 `"1"`；`id` 为通知 UUID v7，其余身份字段和版本遵循上表相同约束。提示不含 `sessionId`、`accountVersion` 或正文。旧四字段提示、缺字段或多字段提示一律丢弃，不根据当前账号或组织推测成员。

服务只读持久通知的 `recipient_membership_id`、`recipient_member_type`、`recipient_identity_version`，将其与提示和连接证明逐项匹配，再执行逐条平台可见性校验。旧行中任一 recipient 证明为 NULL 时仅保留归档，服务不补绑、不迁移，也不向当前成员投递。首版客户通知保持关闭，默认广播仅面向有效员工；私有协议中的客户类型不代表客户通知用途已经开放。

Notification 1 公共合同保持不变：认证输入严格为 `{ token }`；`authenticated` 只含 `contractVersion / userId / tenantId / organizationId / expiresAt` 五字段；`notification` 只含 `contractVersion / id / userId / tenantId / organizationId / applicationId / publicationId / type / title / content / link / createdAt` 十二字段。内部成员、身份版本、账号版本和 session 证明不出现在公共载荷中。

### 源码导航

| 模块 | 职责 |
| --- | --- |
| `config.rs` | 读取并验证显式环境配置 |
| `platform.rs` | 有界内部上下文证明和逐条通知可见性校验 |
| `protocol.rs` | 身份、认证输入、数据库提示和公开通知 DTO |
| `store.rs` | 按 recipient 成员证明读取通知、LISTEN、健康与重连 |
| `scheduler.rs` | 身份分区、有界队列、公平调度与关闭 |
| `server.rs` | Origin、Socket.IO、连接绑定、复验、投递与服务编排 |
| `transport.rs` | TCP 所有权与物理关闭，覆盖未完成握手和空闲连接 |
| `metrics.rs` | 固定低基数指标和依赖健康快照 |

Ctrl+C 和 Unix SIGTERM 触发退出：停止准入、关闭队列和连接、等待受管任务结束、关闭数据库资源。`NOTIFICATION_SHUTDOWN_ON_STDIN=1` 仅为测试驱动启用 stdin EOF 退出，普通生产启动不依赖 stdin。

### 检查与联调

在本仓库根执行，命令与 CI 一致：

```sh
cargo fmt --all -- --check
cargo check --locked --all-targets
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
```

快速检查现有纯库测试可用 `cargo test --locked --lib`，覆盖配置、协议、查询行投影、调度、有界响应和传输销毁。单元测试通过不证明数据库和浏览器真实链路通过。

联调使用平台宿主已有通知连接；它在 `connect` 后发送一次平台会话令牌，收到并校验 `authenticated` 后补拉 HTTP 收件箱、未读数和偏好。应用令牌用于 SDK 发布通知，Socket.IO 连接使用平台会话上下文。

逐项验证：polling、直接 WebSocket、polling 升级；非法/缺失 Origin；首次认证超时、重复认证、错误令牌；用户/租户/组织/session/成员/成员类型/身份版本/账号版本变化；到期与撤权；同组织双身份及旧代消息隔离；每条通知可见性；数据库中断和 LISTEN 重连；平台 API 不可用；队列过载；断网恢复与 HTTP 补拉；退出后不存在遗留连接或后台任务。使用实际授权 API 发布测试通知，避免绕过持久化和授权直接伪造数据库提示作为完整验收。

身份隔离专项位于 `tests/identity_isolation.rs`，包含三个默认忽略的服务集成测试，仅使用 `IDENTITY_PHASE04_TEST_DATABASE_URL` 和 `CI_TEST_POSTGRES_OWNER` 显式选择独占测试 PostgreSQL。owner 必须以 `ci-` 开头、仅含 ASCII 字母数字和连字符，最长 63 字节；URL 仅允许 `postgres/postgresql`、loopback 主机 `localhost/127.0.0.1/::1`，不允许 query 或 fragment。运行时填写独占实例的显式端口和 `/postgres` 管理库；测试的管理员连接固定使用 `postgres`，为每次运行创建随机新库并清理，不接受普通 `TEST_DATABASE_URL` 作为替代。示例值仅用于已由测试运行者独占的实例：

```powershell
$env:IDENTITY_PHASE04_TEST_DATABASE_URL = 'postgresql://ci_test_admin:REPLACE_PASSWORD@127.0.0.1:45432/postgres'
$env:CI_TEST_POSTGRES_OWNER = 'ci-notification-phase04'
cargo test --locked --test identity_isolation -- --ignored --nocapture --test-threads=1
```

专项运行真实通知服务、真实隔离 PostgreSQL 和受控 HTTP authority，验证成员代际、连接撤权、旧提示／旧行拒绝与公共载荷；平台接口由 fixture 模拟，其真实成员资格和通知授权必须由平台自身 PostgreSQL 测试另行证明。该专项不等同于两个真实服务共同运行的端到端验收。这里列出执行要求，不表示本次文档更新已经运行或通过 Rust 门禁、数据库专项或浏览器联调。

常见定位顺序为 `/health/ready` 三项状态、私网指标、平台接口状态、数据库只读权限、来源与代理路径。日志只记录公开请求标识和固定错误，不输出令牌、数据库 URL、平台原始响应或身份上下文。

### 通知服务部署指南

部署单元为 `saas-notification-ws` 二进制或本仓库 Dockerfile 生成的镜像。它通过平台 HTTPS API 校验会话，使用专用只读账号连接平台 PostgreSQL，并在私网监听 3003；公开 `/socket.io/` 由平台网关代理。

#### 构建与交付

在通知仓库根执行：

```sh
cargo build --release --locked --bin saas-notification-ws
docker build --build-arg SOURCE_REVISION=<完整提交SHA> -t saas-notification:local .
```

构建阶段使用 Rust `1.97.0`，运行阶段为 Debian bookworm，安装 CA、curl 与时区数据。镜像使用 `10003:10003`，入口为二进制，默认环境为 production，健康检查访问本地 `/health/ready`。`SOURCE_REVISION` 写入镜像标签，交付时另保存源码修订、锁文件和镜像摘要。

镜像发布到团队 registry 后，以 `repository@sha256:<64位摘要>` 固定部署身份。部署过程使用已审阅镜像；当前仓库 CI 只执行 Rust 检查和构建测试镜像，没有自动发布生产镜像。

#### 数据库权限与前置条件

先在平台完成通知表和触发器迁移，再由数据库管理员审阅 [notification-role.sql](../saas-plateform/backend/notification-role.sql) 并在目标数据库执行。脚本建立或检查专用 `notification_ws` 非特权角色、只读事务默认值和通知所需列的 SELECT 权限；密码通过独立秘密管理渠道配置。脚本不会在通知服务启动时自动执行。

查询需要 `notifications` 的通知 ID、接收用户/租户/组织、`recipient_membership_id`、`recipient_member_type`、`recipient_identity_version`、来源、应用/发布 ID、类型、标题、内容、链接与创建时间。本次成员隔离升级须先完成平台通知迁移，再执行更新后的列级 GRANT；仅升级 binary 或沿用旧列权限不能完成部署。LISTEN 使用 PostgreSQL 通道 `new_notification`；PostgreSQL 没有单独的 LISTEN GRANT。

通知账号不需要、也不应获得 `users` 或 `memberships` 的 SELECT；成员和账号的实时权威状态通过平台内部 HTTP 证明获取。账号不得拥有写入、角色成员关系或管理权限，管理员还需审计 PUBLIC 继承权限。不要授予整表 SELECT 或身份表权限来绕过缺少 recipient 列权限的问题。

服务使用最多 4 个查询池连接和独立 LISTEN 连接，连接应用名分别为 `platform-notification-query`、`platform-notification-listen`。连接失败时会重试并保持未就绪。不要用平台写账号替换通知账号来掩盖权限或迁移问题。

旧通知中缺少 recipient 成员、类型或身份版本的 NULL 行只保留归档；本次新库身份功能没有历史通知回填任务。通知服务不会根据当前 `user_id / organization_id` 为旧行补绑，也不签发、刷新令牌或执行平台迁移。首版客户通知保持关闭，缺省广播只展开到有效员工，员工和客户共用账号或组织不能合并收件箱。

#### 生产环境

必需值为 `DATABASE_URL`、`PLATFORM_API_BASE_URL`、`NOTIFICATION_ALLOWED_ORIGINS`、`METRICS_TOKEN`。显式设置 `NOTIFICATION_ENV=production`；平台 origin 与允许来源必须为精确 HTTPS，包含实际端口且无路径或尾部斜线。服务环境中出现 `JWT_SECRET` 会导致启动失败。

指标 token 与平台签名密钥、数据库密码独立，使用 32–256 个 URL-safe 随机字符。完整的计时、队列与并发参数见 [开发指南](#通知服务开发指南)和 [配置模板](config.env.example)。修改预算后依据连接数、队列等待、丢提示与平台验证指标重新测量容量。

服务默认校验系统 CA。私有 CA 通过 `NOTIFICATION_PLATFORM_CA_FILE` 指向只读挂载的 PEM 公共证书文件，保留主机名和证书链验证；镜像内实际 UID 必须可读。平台 API 不跟随重定向，需直接配置最终 HTTPS origin，且容器必须可解析和访问该公开平台地址。

平台 origin 必须提供 `GET /api/internal/notifications/context-proof`。此路径消费平台会话 Bearer，并在逐条投递时接收 `notificationId`；未经认证的健康探针应得到 401。成功响应是 `proofVersion="1"` 的精确十一字段私有证明，不能改用公开 socket-context 响应或代理缓存证明。身份版本为至少 1 的 i64 整数，账号版本为至少 0 的 i64 整数；完整字段见[开发指南](#通知服务开发指南)。代理和网络规则须允许该内部调用，并保留认证头与 query。

#### 与平台 Compose 集成

以下路径按工作区的兄弟仓库布局引用平台 `saas-plateform/backend`；独立克隆时使用自己平台检出的对应文件，不需要把平台源码复制进通知镜像。

平台提供：

- [compose.notification.yml](../saas-plateform/backend/compose.notification.yml)：增加 profile 为 `notification` 的私网服务。
- [compose.notification.env.example](../saas-plateform/backend/compose.notification.env.example)：部署变量模板。
- [compose.host-nginx.notification.yml](../saas-plateform/backend/compose.host-nginx.notification.yml)：宿主机 Nginx 使用的回环端口叠加配置。
- [compose.notification-ca.yml](../saas-plateform/backend/compose.notification-ca.yml)：可选私有 CA 文件挂载。

将实际平台 env 与通知 env 保存在源码之外。通知部署 env 使用 `NOTIFICATION_DATABASE_URL`、`NOTIFICATION_METRICS_TOKEN`、`NOTIFICATION_IMAGE`，Compose 会映射为容器内服务读取的 `DATABASE_URL` 和 `METRICS_TOKEN`；不要直接把模板中的占位值当成已就绪配置。

在平台 `backend` 目录先渲染并审阅配置，再启动：

```sh
docker compose --env-file /srv/saas/private/platform.env --env-file /srv/saas/private/notification.env -f compose.yml -f compose.notification.yml --profile notification config --quiet
docker compose --env-file /srv/saas/private/platform.env --env-file /srv/saas/private/notification.env -f compose.yml -f compose.notification.yml --profile notification up -d
```

需要私有 CA 时，两条命令均叠加 `-f compose.notification-ca.yml`，并在部署环境指定主机上的 `NOTIFICATION_PLATFORM_CA_FILE` 绝对路径。每次渲染与启动使用同一组 env、Compose 文件及 profile。

平台自带网关时，将私有网关 JSON 的 `notification` 设为 `notification-ws:3003`，再按 [Nginx 网关说明](../saas-plateform/backend/nginx/README.md)重新渲染。若显式配置 `allowedServices`，其中也必须保留 `notification-ws`。先让平台 HTTPS 可用，再等待通知就绪；网关不能依赖通知健康才能启动，否则平台验证会形成启动依赖循环。

已有宿主机 Nginx 时，按 [平台现有 Nginx 接入](../saas-plateform/backend/docs/deployment.md#使用已有宿主机-nginx-部署)使用 `compose.host-nginx.yml`，再叠加通知基础与宿主 Nginx 通知配置。服务默认只发布 `127.0.0.1:13003`，由宿主 Nginx 转发。自定义 `NOTIFICATION_SOCKET_PATH` 时必须同时调整浏览器、代理和服务；平台提供的默认路由为 `/socket.io/`。

代理须保留 Origin、polling GET/POST、Socket.IO 路径与 WS Upgrade，并提供足够长的连接超时。只允许网关到达私网服务；`/metrics` 和健康端点不作为公网业务路由。使用多个实例时，先验证 polling 会话的粘性路由、每实例 LISTEN 与重新连接行为；服务没有共享内存会话或持久提示队列。

#### 验收、监控与退出

验收顺序为数据库迁移与列权限、平台 HTTPS 与内部证明接口、通知依赖就绪、浏览器首次认证、真实通知发布与 HTTP 收件箱、实时提示、成员及账号撤权/到期、网络恢复及进程退出。`/health/live` 正常只说明进程可响应；`/health/ready` 还要求 database、listen、platform 全部 UP。

投递验收需区分同账号同组织的员工与客户、同成员的不同身份版本：员工通知不能被客户连接或新代连接读取；局部成员停用不得撤销另一有效身份，全局账号撤销则应作用于全部连接。旧四字段 LISTEN 提示和 recipient 证明缺失的旧行必须拒绝投递。新提示精确包含八字段，以 `hintVersion="1"` 标识；调度分区包含 user、tenant、organization、membership、memberType 和 identityVersion，账号版本仅由连接证明校验。浏览器的 `{ token }`、五字段 `authenticated` 和十二字段 `notification` 继续使用 Notification 1 公共合同，不暴露私有证明。

`tests/identity_isolation.rs` 使用真实通知服务、隔离 PostgreSQL 和受控 HTTP authority；执行条件见[开发指南](#通知服务开发指南)。平台真实成员／通知授权由平台 PostgreSQL 测试验证，不能将这两组证据称为两个真实服务的端到端联调。部署仍须使用实际平台发布 API、实际会话和浏览器完成上述链路，记录真实结果；本文不表示这些门禁或部署验收已经通过。

私网使用独立 Bearer 抓取 `/metrics`，重点观察连接数、验证并发/失败/耗时、LISTEN 重连、队列等待、提示丢弃和发送接受量。丢提示不改变持久通知，恢复依靠客户端 HTTP 补拉，发送指标不能作为用户已读统计。

平台提供的 Compose 对服务启用只读根文件系统、临时目录、能力移除、无新增特权和 20 秒停止宽限。收到 Ctrl+C / SIGTERM 后程序停止调度、关闭 Socket.IO 与 TCP、等待受管任务并关闭数据库池；不要启用测试专用 stdin EOF 退出作为生产生命周期。

#### 升级与回退

升级前记录镜像摘要、源码修订、平台通知协议、Socket.IO 客户端版本、路径、来源、预算和 CA 配置。在隔离环境重跑传输、认证、撤权、恢复与依赖故障矩阵，再替换生产摘要。

成员隔离升级按平台 recipient 存储与触发器迁移、`notification-role.sql` 列权限、匹配内部证明和八字段提示的通知镜像顺序交付。提前部署的新服务拒绝旧四字段提示；升级窗口可能缺少实时提示，客户端通过当前授权下的 HTTP 收件箱补拉。发布前验证目标组合，不能通过放宽解析或给旧记录补绑成员来恢复提示。

回退时恢复仍能校验具体成员与身份版本的兼容镜像和配置，或临时关闭公开实时路由并保留平台 HTTP 收件箱。通知服务不拥有数据库迁移和持久记录；回退无需通过重发业务事件补偿实时提示。涉及平台通知结构变更时，先确认新旧平台与通知服务组合的兼容性，不能回退到仅按用户／组织猜测身份的投递行为。
