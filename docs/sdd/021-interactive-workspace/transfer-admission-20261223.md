# WS-55 · 多目标行复制准入

2026-12-23 开发验收通过。制品 SHA-256 为 `2eb2aa1ac8e89fd69f3a2a464d773c7c2ebacfc77a52a0e1d67d5590ac1e05fb`。

TaskDefinition 与 PipelineMain 通过 PipelineConfig.validate 共用准入检查。ReplicationDirectory 对所有行目标求源端候选路径的交集，要求一条路径覆盖所有模式和操作。全量和增量拆到不同目标时仍须保证衔接。PipelineEngine 在预检和启动发现表后复核路径要求的主键。创建时没有实表元数据，不能提前保证实表满足约束。

- SourceCapabilityInventory 加载 CSV 扩展后核对 92 个角色。覆盖反转目标顺序、互斥路径、未声明衔接、空主键、纯全量、追加和完整增删改。SOURCE_COMMON_ROUTE_REQUIRED 表示缺共同路径，SOURCE_CAPTURE_PRIMARY_KEY_REQUIRED 表示缺必需的主键。
- 现有各提供者继续验证基线、键表示及重放条件。仅追加的受限目标在实际收到更新或删除时拒绝应用，不过滤事件。未声明行语义的老插件与消息任务保留原检查。WS-57 与 WS-58 继续负责具体路径绑定与恢复。
- 使用候选开发镜像运行 tests/target-sync-modes.py --image <候选镜像> --database-incremental --local-database-incremental。临时副本仅把 MySQL 镜像标签换为本机 mysql:8.4，核对实际版本为 8.4.13。目标为 PostgreSQL 17.12。另执行 bash tests/outbox-recovery.sh <应用JAR>。
- 实测范围为以下隔离场景。其他产品的目录检查不替代 WS-50 的逐产品验收。

## 实测记录

```text
PASS MySQL 8.4.13 accepts connections
PASS PostgreSQL accepts connections
PASS both targets receive the same initial snapshot
PASS the stream advances and reclaims history without writing to the completed target
PASS mixed task restarts at the original stream receipt and leaves the snapshot intact
PASS snapshot-only task releases its payload and exits without opening CDC
PASS console recognizes the stopped snapshot Worker as completed
PASS a missing target table pauses verification and is left for the operator to provision
PASS a same-row-count mismatch pauses only the existing database target
PASS the sibling receives the pending transaction while baseline data stays untouched
PASS correcting the original baseline releases the retained transaction without copying business data
PASS snapshot payload is reclaimed only after both targets record their baselines
PASS restart uses the persisted baseline with reclaimed chunks and unchanged snapshot IDs
PASS the preloaded PostgreSQL baseline is ready with the embedded H2 journal
PASS the original H2 volume resumes CDC on the preloaded table without a fresh baseline
PASS completed snapshot-only task starts and exits cleanly while the source is offline
PASS restarted console restores the completed task without relaunching its Worker
PASS H2_DATABASE -> PostgreSQL snapshot, rollback, replay and resume
PASS H2_DATABASE snapshot, ordered insert/update/delete, resume and gap
PASS PostgreSQL WAL confirms one insert, update and delete
PASS packaged local journal task crash, restart and target readback
```
