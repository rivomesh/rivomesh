# HBase 同构多版本复制

在 HBase 2.1.3 的隔离集群上运行过两种采集方式。源和目标各一张单 Region 表，在同集群不同命名空间使用相同表名。初始化时暂停业务写入，目标使用独占空表，列族与最大版本数一致，禁用 TTL，源端复制范围为 1，目标为 0。保留原生二进制键、限定符、值和显式时间戳。每个批次限同一行，显式时间戳不得复用为不同值，行映像编码后限 512 KiB。

1. 设置 `HBASE_HOME` 指向匹配的发行版，执行 `sh build.sh`。把生成的 JAR 安装到使用该协议的 RegionServer 和写入器的 HBase classpath。应用包通过 Stargate 访问源表和目标 Region 信息。
2. 在源表所在命名空间创建 `rm_cdc_<表名>`，列族 `rm` 不复制且无 TTL。在 `head` 行的 `rm:data` 列写入 UTF-8 JSON。下面的 Region ID 要替换为实际编码名。每次全新初始化要用独立 epoch。
3. WAL_REPLICATION 使用串行 peer，仅包含源表及其全部列族，端点为 `io.github.rivomesh.hbase.replication.OrderedWalEndpoint`。设置 `rivomesh.epoch`、`rivomesh.sourceRegion` 和 `rivomesh.feedProtocol` 与 head 中对应值相同。不要同时设置直写插件的 `rivomesh.nativeTarget`。
4. APPEND_FEED 使用 `HBASE_CELLS_APPEND_V1`。应用侧单一发布者调用 `OrderedWalEndpoint.publishCells(feed, epoch, region, 0, cells)`，保持顺序并确认 head 后再发布下一批。两条路径都保留 Put、Delete、DeleteColumn、DeleteFamily、DeleteFamilyVersion 语义。
5. 在 Worker JVM 设置 `-Drivomesh.hbase.cellWriter=/absolute/path/to/writer`，指向运维管理的可执行文件。固定源表、目标表和各自的 Region 编码名。进程从标准输入读取批次，使用部署端 HBase 凭证，成功时仅在标准输出写确认行，日志发往标准错误。写入器必须在 60 秒内完成。每批启动一个进程，适用于受限规模，未测高吞吐。独立 Region、表名或列族检查失败时不得推进回执。

示例 head

```json
{"epoch":"e1","region":"SOURCE_REGION_ID","sequence":0,"protocol":"HBASE_CELLS_WAL_V1"}
```

示例写入器

```sh
#!/bin/sh
exec /opt/hbase/bin/hbase io.github.rivomesh.hbase.replication.NativeCellWriter \
  orders mirror:orders SOURCE_REGION_ID TARGET_REGION_ID
```

在仓库根目录运行 `python3 tests/fidelity/routes/cells.py <完整应用包> --worker`，测试会创建独立容器、编译 SDK、绑定两个表及 Region，验证强停恢复与原生 Get，完成后清理实例。测试数据及生产端点相互隔离。该多版本协议不兼容旧的最新值投影断点。
