# RM-SDD-020 · Ratis 集群租户与登录

| ID | 验收条件 | 状态 |
|---|---|---|
| AC-CT-01 | 拒绝在单个 Ratis 节点启用本地账号，同一会话跨三节点登录和注销。 | DONE |
| AC-CT-02 | 首次认领原子创建默认租户，跨节点读取和修改租户角色，拒绝越权。 | DONE |
| AC-CT-03 | 盘点各节点账号版本，阻止混合目录直接切换，验证备份、迁移和回退。 | DONE |
| AC-CT-04 | 连接和租户归属原子提交，跨节点可见，过期授权、配额冲突和跨租户操作失败。 | DONE |
| AC-CT-05 | 验证租户任务创建、执行、详情和恢复绑定资源归属与执行节点。 | DONE |
| AC-CT-06 | 验证共享文件版本、配额与归属一致，拒绝跨租户引用。 | DONE |
| AC-CT-07 | 验证工作区查询、变更审批、审计和通知遵守连接权限及租户边界。 | DONE |
| AC-CT-08 | 以单节点为基线，逐项验证所有角色的菜单、读写、诊断与恢复。集群保留节点管理、调度和故障切换，禁止静默降级。 | PARTIAL |
| AC-CT-09 | 允许 HTTPS IP 入口和显式启用的内网 HTTP 组织登录，固定回调地址，保留身份提供方 TLS、登录状态和重放校验。 | DONE |
| AC-CT-10 | 按命名空间和副本数生成逐节点双向 TLS 证书、初始化材料和可直接应用的集群清单。 | DONE |
| AC-CT-11 | 单机和集群独立配置监听、Service、NodePort 和外部地址，验证路径改写、Cookie、页面与组织登录回调。 | DONE |

## 本轮证据

- CT-01、CT-02 由 `OidcBrowserLoginTest` 验证三节点认领、默认租户、会话、角色变更、跨租户拒绝访问和注销。CONFIG 节点拒绝单独激活本地账号。
- CT-03 离线预检增加账号、角色、格式、资源归属和重复字段检查，拒绝多余编号的导出、软链接和重复硬链接。共享目录混合版本升级、冷备恢复和回退通过，授权、变更回执及审计边界哈希一致。隔离副本通过离线重放与恢复测试，未结写入会阻止切换。三个独立 JVM 的共享账号快照一致。替换一个快照为本地目录后拒绝切换。单机冷备经租户及角色迁移后可启动，原备份恢复后账号、角色、版本和修订一致。现场切换仍须另取各 PVC 独立备份。 `tests/ratis-account-preflight.py` · `tests/ratis-authorization-migration-native.py --previous-artifact` · `tests/connectors/TenantMigrationTest.java` · `tests/connectors/TenantBackupSharedTest.java` · `tests/ui/browser-ratis-election.mjs` · `tests/ui/standalone-tenant-fixture.mjs`
- CT-04、CT-06 使用三个入口验证连接、文件的创建和重复提交、过期授权及跨租户隔离。第三个连接被配额拒绝，第二个文件版本跨节点可见，超出字节配额的第三个版本被拒绝。
- CT-05 三节点验证创建、详情、指标和启停。停机后 C 提交分块大小 999，B 读回，重复提交未启动 Worker。B 查到成功回执，其他租户读取回执与采集恢复均返回 403。独立 MySQL 到 PostgreSQL 演练中，真实 Worker 失去多数派后退出，恢复后同代断点只推进一笔，其他节点重复启动被拒绝。租户配置在绑定不变时可跨节点预览、保存和重试。真实 PostgreSQL Worker 从原槽重放停机期间的更新。C 审阅清表，B 批准，C 用新代次恢复，清表和插入在目标端只推进一笔。审批限于支持恢复回执的连接器。 `OidcBrowserLoginTest` · `tests/ratis-worker-recovery.py` · `tests/tenant-postgres-recovery.sh`
- CT-07 设置 `RIVOMESH_MT27_TEST_PORT` 和 `RIVOMESH_MT27_TEST_PASSWORD` 后使用隔离 PostgreSQL 验证 SQL 查询、历史去重、原文权限、跨节点取消和执行 ID 复用。验证拒绝自审、异人审批、跨节点已读和执行提交。
- CT-08 关闭 A 后 B、C 接受原 Cookie，重启 A 后会话与停机参数保留。在 C 注销后 A 返回 401。控制台 438 项模拟界面测试通过。Chrome 同址切换 A、B、C，核对平台管理员的租户切换和导航、租户管理员、指定任务只读成员、无授权成员的菜单和任务详情、配置、启动权限。正常关闭 B 后，租户管理员在 C 刷新仍可见任务和设置，A 接受原会话。三个独立 JVM 中强制终止当选主节点，验证任期递增、同址浏览器访问、旧主重启补齐写入、撤权和注销。11 类租户账号对照单机菜单、设置、任务、连接、审计、配置、诊断、指标和恢复检查。调参等到最终回执后核对。仅管理员能归档及恢复。选主后从另一节点读取绑定、预览并提交重绑，等待最终回执，核对版本变化、只读成员拒绝及跨租户引用拒绝。新增目标复用所属节点预览和离线审批。GaussDB DDL 审批已接入恢复回执。已验证未初始化日志无新增目标审批凭据、伪造的目标审批摘要和过期的 DDL 审批均被拒绝且不改变任务版本。只读重读验证了两张订阅表共五列的 DDL 边界及结构推演。三节点实测 MySQL 8.4 源和 PostgreSQL 17 外部日志，停机并等待日志租约到期后，B 预览，C 提交追加 Redis Streams 目标，最终回执成功，原 PostgreSQL 回执不变。单机开发环境已核对新增列、列注释和部分索引组合的审阅、应用回执及目标过滤条件。隔离测试只模拟 GaussDB 集中式 B 的 JDBC 目录和复制槽响应。B 发起异步审阅，C 取回方案并提交，A 在 PostgreSQL 执行。更换源事务后审批失败，返回 `GAUSSDB_DDL_APPROVED_PLAN_CHANGED`，原表和位点 `0/10` 不变。重审后收到 `GAUSSDB_DDL_MIGRATION_APPLIED`，原记录保留，新增列为空，日志推进到 `0/30` 并暂停。经 B 重提同一请求时复用成功回执，未再次读取 DDL。 `tests/gauss/cluster-ddl-model.py` 实库验收待完成。使用独立 GaussDB 源、专用复制槽和测试表核对真实解码、审批及恢复后的位点。 `tests/ui/browser-ratis-election.mjs` · `tests/ui/tenant-role-task-checks.mjs` `OidcBrowserLoginTest` · `tests/ui/console.test.mjs` · `tests/ui/browser-ratis-tenant.mjs`
  - 在同一套授权样本上运行 `tests/ui/browser-ratis-election.mjs`。单机及三节点均完成平台自定义角色授予、修改会话策略、拒绝越权读取账号和撤权复核。旧主重新加入后复核审计撤权。已复现撤权前读取投票配置时的 503。旧主重新加入后本地配置尚未就绪，现仅对该读取最多重试 1 秒。超时拒绝写入，不重放撤权请求。节点目录 9 项测试通过，三节点选主后连续 12 轮策略修改与撤权通过。另由 `tenant-resource-checks.mjs` 验证连接凭据版本变化、CA 按版本下载与绑定、任务预览与引用导入、审计筛选和导出事件序列一致。
  - `TenantPostgresRecoveryTest.sharedTenantResumesOnOriginalPeer` 在隔离 PostgreSQL 17.12 上启用 commonCutValidation。审阅 TRUNCATE 并恢复后，B 发起校验，C 以同一请求标识重复提交并读取最终回执与报告目录，B 读取唯一报告，结果为 VALIDATION_MATCH，任务保持 PAUSED。Chrome 对照脚本另验证任务操作员、只读角色和无权限成员不能发起、重试或取消校验。此次验证未使用 GaussDB 业务槽。
- CT-09 使用测试身份提供方核对固定回调、HTTPS IP、显式 HTTP IP、重放和密钥轮换。尚未连接现场身份提供方。
- CT-10 运行 `python3 tests/kubernetes-generate.py --nginx`，验证 1、3、5 节点清单、证书指纹和主机名、认领码、权限、可选 PDB 和拒绝覆盖。单机和三节点配置另经 `PlatformConfig.load` 加载。未在容器云创建资源。
- CT-11 上述 Nginx 测试用本地回显服务验证请求路径和查询参数。另由 `LocalNodeSettingsTest` 与 `OidcBrowserLoginTest` 验证外部地址、前缀、登录 Cookie、OIDC 回调、注销和重放。操作步骤见[部署生成器](../../zh-CN/console-and-deployment.md#生成单机或固定成员集群清单)。
