# DSH Remote 共享原生运行时与 HHPI 规范映射索引

> **状态**：跨仓权威规范映射（2026-11-18）
> **主规范库位置**：[`/mnt/cache/src/hapi-dsh/docs/specs/README.md`](file:///mnt/cache/src/hapi-dsh/docs/specs/README.md)

`ds-harness-remote`（默认分支 `hhpi-runtime`）是整个远程多机生态与 HHPI 的**共享核心底座**。本仓库统一拥有端到端加密多机传输（`packages/protocol`、`packages/crypto`、`packages/webrtc`、`packages/client-core`、`remote.multi-host.v1`）、所有原生 Agent 引擎适配器（`packages/native-runtime` 中的 Codex 与 `packages/plugin/src/acp/adapters/` 中的 Antigravity、**Claude Code**、Cursor、OpenCode、Pi、Hermes）、源端历史索引、幂等回执账本以及源 OS 文件/上传/终端服务，同时支撑 **DSH Web（HHPI）**、**DSH Desktop**、**DSH TUI** 与 **Android（DSH Go）**。`hapi-dsh` 仅作为极薄的 DSH Web 多窗格工作区组合壳层消费本仓库。

为避免双仓契约脱节，修改本仓库以下模块前，**必须（MUST）** 先阅读并遵守 `hapi-dsh/docs/specs/` 中对应的权威规范文档：

| 本仓库模块路径 | 职责范围 | 对应的权威规范文档 |
| :--- | :--- | :--- |
| `packages/native-runtime/src/remote/protocol.ts`<br>`packages/native-runtime/src/remote/source-registry.ts`<br>`packages/native-runtime/src/remote/service.ts` | `hhpi:` 四段式规范会话身份、`SourceSession` / `SourcePage` / `SourceChanges` / `SourceReceipt` 协议契约、源注册表 | [Spec 01：拓扑、身份编码与跨机器联邦](file:///mnt/cache/src/hapi-dsh/docs/specs/01-topology-identity-and-federation.md) |
| `packages/native-runtime/src/remote/codex-*.ts` | Class A 守护进程型引擎适配（`codex app-server`、只读不 resume、写锁、原生排队/插话、审批与异步问答、超长图分页） | [Spec 02：双模原生引擎适配与 Web/CLI 共生](file:///mnt/cache/src/hapi-dsh/docs/specs/02-engine-adapters-and-cli-coexistence.md)<br>[Spec 05：输入、发件箱、队列与介入](file:///mnt/cache/src/hapi-dsh/docs/specs/05-composer-outbox-queue-and-interventions.md) |
| `packages/native-runtime/src/remote/acp-adapter.ts`<br>`packages/plugin/src/acp/adapters/antigravity-process.ts`<br>`packages/plugin/src/acp/adapters/antigravity/*.ts` | Class B 单实例 CLI 引擎适配（双文件增量字节游标直读、紧凑 JSON 参数解码、`fs.watch` 实时推送、发送前 `mtime` 过期 Worker 自动重拉、90s 空闲回收、Linux `systemd`/SSH OAuth 文件凭据保护、子代理血缘扫描） | [Spec 02：双模原生引擎适配与 Web/CLI 共生](file:///mnt/cache/src/hapi-dsh/docs/specs/02-engine-adapters-and-cli-coexistence.md)<br>[Spec 06：工具卡片、文档产物与富媒体](file:///mnt/cache/src/hapi-dsh/docs/specs/06-tool-cards-artifacts-and-rich-media.md) |
| `packages/native-runtime/src/remote/event-index.ts`<br>`packages/native-runtime/src/workspace/app-service-types.ts` | 源端单调 `(epoch, seq)` 事件索引、窗口上下文闭包、跨设备阅读水位与注意力路由契约 | [Spec 04：连续历史窗口、虚拟化与阅读水位](file:///mnt/cache/src/hapi-dsh/docs/specs/04-history-virtualization-and-reading-sync.md)<br>[Spec 08：后台通知、分享、导出与错误恢复](file:///mnt/cache/src/hapi-dsh/docs/specs/08-notifications-sharing-export-and-error-ux.md) |
| `packages/native-runtime/src/remote/operation-ledger.ts` | 幂等操作账本（`operationId`、`accepted / rejected / indeterminate`、真实观测坐标 `observed`） | [Spec 05：输入提交、幂等发件箱与原生队列](file:///mnt/cache/src/hapi-dsh/docs/specs/05-composer-outbox-queue-and-interventions.md) |
| `packages/native-runtime/src/workspace/source-api.ts`<br>`source-files.ts`、`source-uploads.ts`<br>`source-terminal-service.ts`、`source-navigation-api.ts` | 源 OS 文件系统原子读写、Git 状态与 Diff、分块断点续传上传、资源归属型持久化 PTY 终端、`resumeContext` 终端续接元数据 | [Spec 07：源端文件、Diff、终端与 CLI 续接](file:///mnt/cache/src/hapi-dsh/docs/specs/07-workspace-files-diff-terminal-and-handoff.md) |
| 发布打包（`@dsh-remote/native-runtime` Release 与 `ds-harness-remote` 唯一文件名插件包）及 AI 编码力工边界 | 跨仓版本锁定、Linux/Windows `S4U` 安全热更新、定向单测门禁 | [Spec 09：安全边界、打包发布与跨系统运维](file:///mnt/cache/src/hapi-dsh/docs/specs/09-security-deployment-and-multi-os-operations.md)<br>[Spec 10：分层验证门禁与 AI 力工治理](file:///mnt/cache/src/hapi-dsh/docs/specs/10-verification-and-agent-governance.md) |
