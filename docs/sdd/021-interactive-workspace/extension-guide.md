# 只读工作区扩展示例

[English](extension-guide.en.md) · [验收记录](baseline.md)

此示例仅演示连接器注册与只读 SPI。它没有数据库驱动实现，不会连接外部主机，也没有 HTTP 写入入口。需要 Python 3.11 以上、JDK 21 以上和包含 H2 的完整应用包。示例使用现有应用类路径，无需安装测试驱动。

## 从干净目录验收

在仓库根运行。将 BASE_REF 设为验收记录中独立审核的核心基线。禁止把待检查的提交直接当成基线。

```sh
./build/maven -B -s build/settings.xml -pl :rivomesh-app -am -DskipTests package
ARTIFACT="$PWD/runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar"
python3 tests/workspace-extension-boundary.py --base "${BASE_REF:?}" --artifact "$ARTIFACT"
python3 tests/workspace-extension-install.py --artifact "$ARTIFACT"
```

每次安装验收会生成一个新产品标识，在临时目录展开 [示例源码](../../../tests/fixtures/workspace/ExampleProvider.java.in)，编译两个独立 JAR，仅在测试 JVM 类路径附加其中一个。装载顺序为无包、表格版、JSON 版、无包。每一步检查产品目录、无凭据表单、双语标签、声明视图、只读假数据、撤权拒绝、禁止修改及审计摘要。审计测试只检查摘要构造，不证明 HTTP 审计落库。退出时清理测试目录。再次运行即完成换名回归。

## 扩展边界

- 由插件提供 META-INF/services 下的 JdbcWorkspaceProvider 和 WorkspaceExtension 声明，表单在 META-INF/rivomesh/connection-forms/产品标识.json。模板使用 NONE 认证，标签按中文、英文排序。真实连接器必须自行校验地址、认证与受管证书。
- 能力版本为 1。声明 BROWSE 不会启用写入、发布或运维。示例仅接受 example 句柄与单行上限，真实实现必须重新核对目标与资源权限。不要把浏览器提供的地址或命令直接交给驱动。
- 页面只认识内置视图键。安装同类产品不应在公共 JavaScript、核心依赖或产品清单添加名称分支。回退时移除测试 JAR 并重启隔离进程。禁止共用生产连接或复制槽。

| 现象 | 核对项 |
|---|---|
| catalog mismatch | 核对两份服务声明、版本及运行时类路径 |
| form missing | 确认表单与实现位于同一个 JAR，文件名大小写和产品标识一致 |
| availability mismatch | 核对能力冲突、依赖及版本，禁止靠放宽授权恢复 |
| Changed protected path | 审阅核心差异，产品扩展提交不能改动受保护文件 |
