# NebulaGraph 3.8 · 实验性连接器

连接类型为 `NEBULAGRAPH`。使用原生 Java 客户端直连 graphd，例如 `nebula://graphd.internal:9669`。用户名与密码分别保存，地址不含凭据、图空间和查询参数。当前仅支持可信内网的明文连接。设置版本约束时账号还需能执行 SHOW HOSTS GRAPH。

## 工作区

连接目录依次列出图空间、点标签或边类型、属性。查询仅接受以下结构化操作，不能透传任意 nGQL。示例里的图空间和对象要换成实际名称。

```json
{"operation":"spaces"}
{"operation":"objects","space":"lab"}
{"operation":"describe","space":"lab","object":"tag_person"}
{"operation":"preview","space":"lab","object":"edge_knows"}
```

预览上限为 500 行。空间、类型和属性使用简单英文标识符，最长 63 个字符。名称以字母或下划线开头。目录排除内部 rm_feed_ 标签。当前无工作区写入和审批入口。

## 源端到 PostgreSQL

选择一个空间。全量按 VID 或起点、终点、Rank 排序分页，每页最多 256 行。需要暂停写入、DDL 和 TTL 到期，保持基线不变。MATCH 排序会消耗服务端资源，先在小规模数据上试用。

| 输出列 | 含义 |
|---|---|
| entity_id | 文本主键。点使用 JSON 数组 [VID]，边使用 [src,dst,rank] |
| properties | JSON 对象，仅包含所选标签或边类型的属性 |

增量使用 APPEND_FEED 和 PUBLISHED_BATCH_V1。它依赖业务发布，无法从普通图查询自动捕获删除。每个任务仅选一个对象。冻结基线后，上游在同一空间的 `rm_feed_<对象名>` 标签写入 payload 字符串。例如 tag_person 使用 rm_feed_tag_person，VID 须能保存 head 和所有批次名。使用独立保留的 VID，避免与业务顶点共用。每批先持久化不可变记录，再推进 head。tableId 使用任务发现的表标识。重启期间保留历史记录。每行包含完整的两列字符串。

```json
{"tableId":"<tableId>","epoch":"v1","sequence":1}
{"tableId":"<tableId>","changes":[{"op":"I","after":["[123]","{\"name\":\"Ada\"}"]}]}
```

上面分别是 head 和 v1-1 的内容。更新用 U 加 before 和 after，删除用 D 加 before。每次重新全量前重新建立冻结基线与批次世代。

## PostgreSQL 到目标端

使用专用、空的 FIXED_STRING(64) 图空间，预建 `CREATE TAG rm_row(payload string)`，禁止 TTL 与其他写入者。仅映射一个源 schema。源表按顺序包含 entity_id 文本主键和 properties JSON 或 JSONB。写入 VID 由管道、订阅、表标识和主键生成。payload 保存原表名、主键与属性。删除仅移除 rm_row 标签。目标是行投影，不会还原原图拓扑。不要将此空间用于已有业务图或就地重建，重新全量时使用新空间。批次写入期间可能观察到中间状态。

## 验收

用 JDK 21 或更高版本执行 `build/maven -DskipTests package`，确保本机已有 Docker 镜像 `postgres:17.12`，然后在仓库根目录执行 `bash tests/nebulagraph/live.sh`。脚本创建临时容器和独立网络，graphd 与 PostgreSQL 仅映射到本机随机端口。测试结束后自动清理。

- 连接器测试使用内存日志和 NebulaGraph 3.8.0 单分区单副本，覆盖点边、属性、分页全量、发布增删改、重复投递和断档拒绝。
- 任务测试用打包后的程序和本地持久日志，分别运行 NebulaGraph 到 PostgreSQL 17.12 和反方向的两个独立任务。在全量与增量插入后强制终止进程，离线发布变更，使用原日志重启并核对最终数据。验证发布世代变化或批次缺失会阻止续读。测试脚本中的 Peer 仅负责模拟上游发布和读取实际图数据。
- 发布前仍需目标身份变化、多分区、多副本故障恢复及制品验收。

使用 `python3 tests/recovery/nebula_live.py <jar> <report.json>` 运行以上脚本并为当前制品分别生成源端和目标端验收记录。验收仅覆盖上述单分区测试范围，不代表原生 WAL 或多副本可用。
