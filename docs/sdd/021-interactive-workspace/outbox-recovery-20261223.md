# WS-56 · 本地持久日志恢复验收

2026-12-23 开发验收通过。制品 SHA-256 为 `ea0526e4cfcec83060b129237a08d87c9431b12afa766676c63c3d12ec682ba7`。

运行 `bash tests/outbox-recovery.sh runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar`。脚本使用随机端口上的独立 H2 TCP、临时文件日志和 PostgreSQL 17.12 容器。只清理本次创建的容器和临时目录。

- OutboxProbe 在不同源 epoch 与日志代次下写入并重开 JdbcJournal。重复提交同一事务后序号与记录数不变。按旧版 v1 字段构造首笔位点后续传，验证缺失变更检测。相同序号更换源 epoch 后拒绝旧位点。目标端另验证冲突回滚与重放。
- outbox_task.py 运行打包应用的 run 命令。全量回读 1,10 后提交 2,20，确认目标可见才强制终止进程。停机期间同一事务把首行改为 1,11 并删除第二行。沿用原本地日志和配置重新启动，回读仅余 1,11。
- 全量后在临时目标库创建 test_decoding 观察槽。观察到该表提交的增量操作按顺序为 INSERT、UPDATE、DELETE，各一次。观察槽仅用于测试统计。未更改目标表，不放宽触发器保护。
- 此结果覆盖上述单机任务和 v1 位点结构。未使用旧版二进制升级，未模拟宿主机掉电，不代表其他产品或多节点发布验收。

## 脚本通过记录

```text
PASS H2_DATABASE -> PostgreSQL snapshot, rollback, replay and resume
PASS H2_DATABASE snapshot, ordered insert/update/delete, resume and gap
PASS PostgreSQL WAL confirms one insert, update and delete
PASS packaged local journal task crash, restart and target readback
```
