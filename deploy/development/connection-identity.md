# 单机连接账号升级

同一连接的源端和目标端共用账号与凭据，各用途仍保留自己的业务参数。轮换时提交 expectedRevision 和 credential。已绑定任务仍需明确采用新修订。受限查询档案的专用账号保持隔离。

1. 升级前保存旧镜像、控制器卷和密钥的受保护备份，用 verify.py --capture-checkpoints 保存任务基线。先在隔离副本演练。只停止应用，保留数据库和 CDC 日志。
2. 使用新版应用 JAR 和 JDK 21 编译同目录的 MigrateConnectionIdentity.java。以控制器文件属主运行，确保没有其他写入者。

```sh
javac -cp "$JAR" -d "$CLASSES" deploy/development/MigrateConnectionIdentity.java
java -cp "$CLASSES:$JAR" io.github.rivomesh.platform.MigrateConnectionIdentity "$CONTROLLER" check
java -cp "$CLASSES:$JAR" io.github.rivomesh.platform.MigrateConnectionIdentity "$CONTROLLER" apply
java -cp "$CLASSES:$JAR" io.github.rivomesh.platform.MigrateConnectionIdentity "$CONTROLLER" check
```

3. CONTROLLER 指向包含 controller.lock 和 connections 的目录。仅清除空值或与连接一致的用途认证字段。遇到不同账号或凭据时全批中止。在旧版按身份拆分连接，核对权限、任务引用及目标回执，停止相关任务后重新绑定，再次检查。禁止直接改写 Ratis 日志或快照。
4. apply 在控制器目录生成 connection-identity-backup-* 加密备份。最终检查应为 pending=0。启动新镜像后使用 verify.py --compare-checkpoints 和 --strict-checkpoints 核对修订、位点及回执，确认同步恢复后开放编辑。
5. 若写入中断，在应用停止期间核对备份完整性，使用原密钥及本次备份中的 .connection 文件覆盖对应记录，恢复旧镜像并复查基线。恢复时保留最新任务日志和断点。若已发生后续连接编辑，须逐项核对，避免覆盖新修订。
