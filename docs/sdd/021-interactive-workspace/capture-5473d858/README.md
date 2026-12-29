# 自动采集与分片日志实测 · 2026-12-27

复用制品 `5473d8581506180bfe59c6a15431a3ccd2096f7b06f797e357bcc36b08563847`。管理组件安装在源库侧。控制台使用开发环境资源覆盖。未修改业务连接、复制任务、检查点或静态验证声明。

|产品|实测结果|边界|
|---|---|---|
|[H2 2.2.224](h2-trigger.txt)|已验证触发器|TCP、PUBLIC、单表，测试保存点、回滚、两个并发写入者、重开和复制进程强停恢复|
|[Oscar V8.0.251217](oscar-trigger.json)|已验证触发器|SYSDBA，事务临时表隔离，另见下方独立验证的 CREATE CDC 路径|
|[HANA Express 2.00.089.06](hana-trigger.json)|已验证触发器|HXE 租户、SALES、更新事务 ID，未证实外部 redo 订阅。报告保留测试时的脚本名 hana_trigger.py，已合并至 managed_trigger.py|
|[Cloudberry 2.2.0](cloudberry.json)|双主分片 2PC 恢复已验证|test_decoding、HEAP、REPLICA IDENTITY FULL。协调节点遇到 RM_XACT_ID 112，gp_distributed_log 查询未返回可关联记录|
|[Greenplum 6.25.3](greenplum.json)|双主分片 2PC 恢复已验证|自编译 rm_gp_probe，仅识别测试表的两列 int4。更新拆成 DELETE 与 INSERT，删除只有主键。协调节点同样无法解码 RM_XACT_ID 112|

三种触发器方案均由业务表普通 DML 驱动。检查冻结基线、已提交新增、回滚排除、复制进程停止时同一事务更新和删除、重启后 PostgreSQL 17.12 目标回读和 WAL 中三种操作各一次。Oscar、HANA 还直接验证了源标识变化和缺失事务拒绝。H2 的缺口与身份检查由同次回归中的独立读取器探针覆盖。仅适用于本次单表、有主键、两列整数的业务测试范围，不覆盖任意字段类型、DDL、TRUNCATE、故障切换或无损在线迁移。

这些扩展改变的是谁负责写入变更表。运行时读取协议仍是 TRANSACTIONAL_OUTBOX，不新增或重复计入[复制矩阵](../review-5473d858/README.md)的实测路径。新安装需独立基线，禁止把历史任务直接指向新 epoch。

## 安装与撤回

只在新建、停写的测试范围安装。由管理员检查 DDL、主键、完整字段清单和表结构，禁止与旧变更表或业务双写同时使用。不要将安装器的 DDL 权限授予复制账号。需要安装后验证业务写入账号能执行触发器，HANA 还需要可见本连接的 SYS.M_TRANSACTIONS。首次上线或执行 DDL 前应暂停写入并重新核对结构。脚本按表串行更新头记录，适合小事务。监控日志增长和锁等待，禁止擅自删除仍被检查点依赖的行。DDL 分步提交，发生错误须保持停写并核实部分创建的对象。

从仓库根目录运行。H2 须把仅含 H2Capture 类的扩展 JAR 加入源库服务端 classpath 后重启服务。使用与服务器一致的 Java 和 H2 2.2.224，安装命令从环境变量 H2_PASSWORD 读取密码。

```sh
work=$(mktemp -d)
javac -cp "$H2_JAR" -d "$work" connectors/products/relational/h2-database/trigger/H2Capture.java
jar cf "$work/h2-capture.jar" -C "$work" io
# 在服务器加载扩展后，从专用管理连接安装
java -cp "$work/h2-capture.jar:$H2_JAR" io.github.rivomesh.h2.capture.H2Capture "$H2_TCP_URL" "$H2_USER" ORDERS
python3 tools/capture/profiles.py H2_DATABASE
python3 tools/capture/managed_trigger.py --product SAP_HANA SALES ORDERS ID N
python3 tools/capture/managed_trigger.py --product OSCAR SYSDBA ORDERS ID N
```

后两条仅生成 SQL，按完整语句依次执行，保留触发器体内分号。一个新 schema 对应一张示例源表，禁止在已有 RM_CDC_HEAD 的 schema 中重复运行。生成后复核目标、列名大小写及顺序。H2 示例只支持普通未加引号的大写标识符。无论哪种安装方式，先做回滚和目标端核对，再恢复业务写入。撤回时先停写，消费至已提交末位，保存检查点并停任务，再移除本次创建的触发器。保留日志、头记录和临时表定义直至确认无需回退，禁止删除业务表。H2 须在删除触发器后才能卸载扩展。

## 隔离复测

```sh
run=$(mktemp -d)
bash tests/outbox-recovery.sh "$B" --h2-trigger
python3 tests/recovery/outbox_live.py "$B" OSCAR "$run/oscar-trigger.json" --trigger
# 仅在已同意 SAP 许可的本机 ARM 环境
python3 tests/recovery/hana_live.py "$B" "$run" --rosetta --agree-to-sap-license --trigger
python3 tests/fixtures/workspace/mpp_decoding.py CLOUDBERRY GREENPLUM
python3 -m unittest discover -s tests/recovery
node tests/replication-console.cjs
```

### WS-101、102、103 的实库范围

在两套独立临时集群中停写建槽，读取包含一行的全量快照。回滚一笔，让事务 A 插入第 13 号键并等待。事务 B 插入 1 至 12 号键并先提交。A 更新全部 14 行，删除 0 至 5 号和第 13 号键后提交。两次提交的全局事务号递减，提交位点递增。用 pg_waldump 或 pg_xlogdump 读取协调节点物理 WAL，以分布式提交记录的 LSN 排序。按分片本地事务号把逻辑事件关联到 COMMIT PREPARED，再用 Cloudberry 的 gxid 或 Greenplum 的完整 gid 对应协调节点。要求 PREPARE、两个参与者的提交、协调节点决议及 FORGET 齐全。每笔检查点同时保存协调位点和两个分片的逻辑提交位点。

回放第二笔仅写完一个分片时强制进程退出，重开 SQLite 验证仍有第一笔的 13 行。重放至 7 行并与源库逐行比较，重复恢复后才消费复制槽。两个分片之间重开目标端检查点，复查第一分片已确认，再确认第二分片，检查无剩余事件。负例覆盖决议缺失、参与者缺失、越界、身份不符与拓扑变化。原始事件和位点见上表 JSON。

仅验收固定拓扑、两列整数、两主分片均参与的封闭窗口。回放使用测试目标和已读取的窗口，未验证在线连续采集、单阶段提交、部分参与者、分片迁移、重分布或生产目标。诊断插件不可安装到业务集群。现有任务和运行时采集路径不变。

### WS-98 · [Oscar 系统 CDC 实测记录](oscar-subscription.json)

使用 `python3 tests/recovery/oscar_subscription.py "$B" "$run/oscar-subscription.json"` 启动两个全新容器。JAR 仅提供 JDBC 依赖，独立编译 `connectors/products/relational/oscar/native/OscarCdcWindow.java`。新建 SYSDBA.ORDERS，在停写状态订阅 `CREATE CDC RM_FEED ON SYSDBA.ORDERS (N) BY PRIMARY KEY`，从 SYS_CDC 核对源表和订阅 OID。无需应用双写或安装自定义触发器。

- 限定 V8.0.251217、单表、整数主键 ID 和非空整数 N。读事务以 READ COMMITTED 加表级 SHARE 锁，等在途写入提交后再读。会阻塞写入，限可接受短暂停写的小表。禁止并发 DDL、TRUNCATE、清理订阅历史及复用其他源的检查点。
- OP_SEQ 在提交前分配，回滚会跳号。同一序号的主键变更按 D、I 排序。检查点保留完整已确认前缀、源和订阅标识，与 PostgreSQL 镜像同事务提交。恢复时逐条校验，窗口溢出、历史变化、切断同序号事件均拒绝。每个窗口核对源表终态，不能保证还原未被订阅捕获且随后被抵消的中间事件。
- 未暴露业务事务边界，不能把 OP_SEQ 当成提交序号。单独验证系统订阅，未将其设为生产任务默认路径。

### WS-100 · [HXE 远程订阅诊断](hana-subscription.json)

在独立 HXE 2.00.089.06 租户用 hanaodbc 自连接验证 SQL 接口，未访问业务系统。虚拟表读取到初始行，订阅登记成功。首次未启动 dpserver，QUEUE 返回 129。改用容器内 SYSTEMDB 客户端为 HXE 注册服务，确认 dpserver 在 39043 端口后重试，订阅仍为 CREATED，QUEUE 返回 256，内部错误 151077 指明远程源未指定代理或代理组。没有验证分发、增量、回滚和恢复。此结果仅适用于该适配器与配置，不能推断其他版本或云端功能。

复测命令为 `python3 tests/recovery/hana_live.py "$B" "$run" --rosetta --agree-to-sap-license --subscription`。只在已接受许可的本机隔离环境使用。复测脚本已合并服务注册步骤，报告区分虚拟表、登记、排队、分发和目标数据，缺少任何一步都返回失败。完整验证还需要带受支持适配器和已配置代理的专用测试环境。该接口与 [SAP SDI 的 HANA 触发器适配器](https://help.sap.com/docs/HANA_SMART_DATA_INTEGRATION/cc7ebd3f344a4cdda20966a7617f52d8/50d9bc0aa8164838aefa3a32ac496164.html) 及本项目自建触发器分别记录。

### WS-104 · 2026-12-28 复核

「连接器能力」的「当前构建待实测」筛选按路径检查实测范围。未绑定当前 JAR 报告、检查项不全或尚未通过的路径会保留，角色筛选可进一步区分源端和目标端。独立测试的说明单列，不能代替任务路径的报告。当前 47 个产品、92 个角色、103 条路径中，三种产品共六条路径待实测。

|产品|源端|目标端|缺少的实测条件|
|---|---|---|---|
|Db2|DB2_READ_LOG_V1、TRANSACTIONAL_OUTBOX|TARGET_APPLY|[隔离复测](db2-retry.json)使用 6 GiB 内存、2 GiB 共享内存和 65536 文件描述符限制。实例创建成功，管理器仍报 SQL1042C，db2sysc 提前退出。需要能启动实例并执行日志归档与恢复的环境。|
|PolarDB|TRANSACTION_LOG|TARGET_APPLY|需要可写的 PolarDB MySQL 专用测试主库，验证 Binlog、快照衔接及目标端恢复。|
|GaussDB|LOGICAL_REPLICATION|已通过|本地开发版拒绝逻辑解码，需要可用的逻辑复制槽及增量恢复环境。|

使用同一制品与矩阵导出的目录 JSON 运行以下检查。

```sh
node tests/replication-console.cjs "$inventory"
RIVOMESH_TEST_CATALOG="$inventory" node --test --test-name-pattern="installed inventory pending routes" tests/ui/console.test.mjs
```

更新的是本地开发控制台资源。运行时制品及验证矩阵保持不变，部署时应检查 JAR 摘要及矩阵固定值。
