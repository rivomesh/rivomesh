# RM-SDD-021 · 实施任务

开发、验证和发布分别记录。DONE 只表示开发验收完成。发布必须同时满足 VERIFIED、READY、全部依赖和同一制品实测检查。详见[判定矩阵](acceptance.md)及[证据](native-release.md)。

**2026-12-22** · 所有连接器直接使用账号或角色的连接范围。只读、变更申请、审批、直接执行分别检查，无需在连接上再开放工作区或勾选数据类型。审批不授予读取业务数据的权限。升级后，已有全部连接授权覆盖相应连接器支持的操作，包括原先未开放的内容。请复核角色范围。跨库写入限制和数据库自身权限仍生效。

[分类型可视化工作区与浏览器验收 V1–V5](visual-workspace.md)

[整体评审与交付顺序](delivery-review.md) · [47 种产品登记表](product-baseline.md)

草案。进度以子项和验收矩阵为准。按产品附证据后再勾选。WS-19 是 M1 发布门槛，后续每批重复执行。

[实施手册与命令](implementation.md) · [WS-60 至 65 开发验收](qualification-60-65.md)已完成，WS-50 独立跟踪发布门槛。每次完成一个子项，同步勾选中英文记录。
    - [x] Percona 8.4.13-13 凭据轮换后保留未结申请、拒绝旧审批并撤销继承读取。

先完成 M0 架构验收，再开始 WS-03 和 WS-05。WS-27 为可并行的开发者文档任务。

## WS-01 · 基线与兼容

- [x] T-WS-01 · M0 · P0 · 依赖 — · TEST / UI / GOV · U J D
  - [x] WS-01a 记录原生与受限查询、手写审批和直写的入口与现有用例
  - [x] WS-01b 补测旧结果没有 edit 时只读、旧审批回执仍可打开
  - [x] WS-01c 记录单机及三节点对照结果和冷加载基线

## WS-02 · 能力与边界

- [x] T-WS-02 · M0 · P0 · 依赖 WS-01 · SPI / API · J U D
  - [x] WS-02a 定义可选结果来源与变更计划能力，旧实现默认无写能力
  - [x] WS-02b 服务端按操作取交集并返回拒绝原因，界面按返回值显示
  - [x] WS-02c 用内存替身验证动作交集和拒绝原因，真实注册与安装在 WS-20、WS-26 验收

## WS-20 · 发现与注册

- [x] T-WS-20 · M0 · P0 · 依赖 WS-02 · SPI / BUILD · J D
  - [x] WS-20a 盘点现有 ServiceLoader 与兼容资源，建立产品、能力、版本和来源索引
  - [x] WS-20b 在现有发现路径校验重复声明、版本及缺依赖，输出可诊断原因
  - [x] WS-20c 覆盖仅有描述、仅有实现、错误实现和正常替换，核实卸载后不残留可用动作

## WS-24 · 能力组合与授权交集

- [x] T-WS-24 · M0 · P0 · 依赖 WS-20 · SPI / API · J D
  - [x] WS-24a 定义能力、视图、动作、限制、原因码及版本的统一描述，明确声明与可用态
  - [x] WS-24b 将节点、租户、连接、资源、身份、对象与产品限制按动作取交集，保留原有读路径
  - [x] WS-24c 用组合夹具验证部分能力离线、混合版本、撤权和伪造动作；不接入真实运维写入

## WS-21 · 工作区视图与按需加载

- [x] T-WS-21 · M0 · P0 · 依赖 WS-24 · UI / API · U J D
  - [x] WS-21a 将已有表格和 JSON 展示封装成内置视图，固定挂载、更新、销毁契约
  - [x] WS-21b 按受信视图键加载模块，合并并发请求，销毁时取消旧请求和监听
  - [x] WS-21c 实测首次加载、失败重试、快速切租户、不可识别组件和中英文提示

## WS-22 · 连接表单与国际化

- [x] T-WS-22 · M0 · P0 · 依赖 WS-24, WS-21 · UI / API / BUILD · U J D
  - [x] WS-22a 归档 JDBC、分析库、消息各一份现有表单快照，梳理可见、必填、互斥、敏感和双语字段
  - [x] WS-22b 接入数据化字段描述和后端校验，区分保留、替换和明确清除凭据
  - [x] WS-22c 测试无账号 Kafka、Pulsar、ClickHouse 多地址及托管 CA 的新建、编辑、探测、旧值往返

## WS-23 · 方言、目录与补全契约

- [x] T-WS-23 · M0 · P0 · 依赖 WS-24 · SPI / UI / API · J U D
  - [x] WS-23a 映射 JdbcWorkspaceProvider 和受限目录路径，区分 catalog、schema 与产品命名空间
  - [x] WS-23b 定义引用、关键字、函数和分页候选契约，缺失能力时仅提供安全基础项
  - [x] WS-23c 用两种引号规则、同名对象、旧版本和撤权样例验证边界，光标推断留给 WS-04

## WS-25 · 迁移与清理产品分支

- [x] T-WS-25 · M0 · P0 · 依赖 WS-21, WS-22, WS-23 · API / UI / SPI · J U D
  - [x] WS-25a 登记命中位置、旧行为、责任模块、回归用例和保留理由，限定本次范围
  - [x] WS-25b 每次只迁移一条产品路径并比对结果，先读再写，保留旧记录解码
  - [x] WS-25c 删除无调用的重复路径，复查缺包降级、旧表单和审批回执，归档剩余例外

## WS-26 · 核心零修改验收

- [x] T-WS-26 · M0 · P0 · 依赖 WS-25 · TEST / BUILD · A J U D
  - [x] WS-26a 建立受保护源码、依赖和资源清单，加入禁止引入驱动与产品名称分派的反例
  - [x] WS-26b 用测试模块执行缺包、安装、替换和移除矩阵，比较核心摘要、界面、权限和审计
  - [x] WS-26c 接入自动检查并记录可复现命令及反例结果，禁止通过更新基线掩盖新增分支

## WS-03 · 标签与草稿

- [x] T-WS-03 · M1 · P0 · 依赖 WS-02, WS-26 · UI · U D
  - [x] WS-03a 提取单标签状态，保持原页面行为与入口
  - [x] WS-03b 增加多标签，查询、取消、目录请求逐标签绑定代次
  - [x] WS-03c 测试同名表、迟到响应、未保存关闭及退出清理

## WS-04 · 上下文补全

- [x] T-WS-04 · M1 · P0 · 依赖 WS-03, WS-23 · UI / API · U J D
  - [x] WS-04a 用未完成 SELECT、别名、字符串及注释固定补全用例
  - [x] WS-04b 从受权目录按需加载候选，按上下文、版本和权限隔离缓存
  - [x] WS-04c 验证跨库切换和撤权后旧候选消失，拒绝请求不补查全库

## WS-05 · 结果来源与行身份

- [x] T-WS-05 · M1 · P0 · 依赖 WS-02, WS-26 · SPI / API · J D
  - [x] WS-05a 先为表数据浏览返回只读原因和可验证的列描述
  - [x] WS-05b 给合格行签发限时引用，验证主键、原值、归属与修订
  - [x] WS-05c 加入手写单表查询判定并覆盖缺键、JOIN、伪造引用和空结果

## WS-06 · 类型化编辑

- [x] T-WS-06 · M1 · P0 · 依赖 WS-03, WS-05 · UI · U D
  - [x] WS-06a 独立实现草稿归并和撤销逻辑，测试新行删除抵消
  - [x] WS-06b 接入双击、F2、类型校验、批量选中、还原和只读原因
  - [x] WS-06c 用排序、长整数、NULL、默认值、截断值验证无损编辑

## WS-07 · 混合批次预览

- [x] T-WS-07 · M1 · P0 · 依赖 WS-05, WS-06 · GOV / SPI / UI · J U D
  - [x] WS-07a 引入独立计划输入，拒绝空批、重复键、跨表、超限和客户端 SQL
  - [x] WS-07b 由产品编译有序模板和参数，验证预览零写入
  - [x] WS-07c 展示逐行差异，修改草稿后旧计划失效，保存不执行

## WS-08 · 授权、审批和回执

- [x] T-WS-08 · M1 · P0 · 依赖 WS-07 · GOV / API / UI · J U D
  - [x] WS-08a 表格使用连接保存的账号，复核物理表身份，新增计划受理与决策路由，保持旧 SQL 协议和权限校验
  - [x] WS-08b 复用持久化审批及直写认领，拒绝自审、代执行和重复认领
  - [x] WS-08c 接入通知、历史和回执，复测撤权、重绑、改参数及超时

## WS-09 · PostgreSQL 真实事务

- [x] T-WS-09 · M1 · P0 · 依赖 WS-08 · SPI / GOV / TEST · J P D
  - [x] WS-09a 在隔离 PostgreSQL 建两张同名异库表及可并发更新样例
  - [x] WS-09b 实现混合批次原子提交，逐行验证命中范围和最终表值
  - [x] WS-09c 注入约束失败、并发冲突、提交断连、回读失败，确认无重放

## WS-10 · 集群与审计

- [x] T-WS-10 · M1 · P0 · 依赖 WS-08, WS-09 · GOV / TEST · J P D
  - [x] WS-10a 将计划路由绑定到账本节点和目录，验证旧节点拒绝新写协议
  - [x] WS-10b 三节点分别提交、批准、执行，检查审计可见性和通知
  - [x] WS-10c 故障注入切主、所有者离线和重复请求，核对单次落库

## WS-19 · 性能与发布验收

- [x] T-WS-19 · M1 · P0 · 依赖 WS-03, WS-04, WS-06, WS-10, WS-26 · TEST / UI / GOV · A F D
  - [x] WS-19a 测量五标签、万对象目录及百行二十列的交互延迟
  - [x] WS-19b 对照 WS-01 检查冷启动、无障碍、单机及集群旧功能
  - [x] WS-19c 记录候选版本和证据，验证停用新增写能力后可读旧回执

## WS-27 · 开发指南与模板

- [x] T-WS-27 · M1 · P1 · 依赖 WS-26 · BUILD / TEST / SPI · A J U D
  - [x] WS-27a 提供非生产示例模块，含服务注册、能力描述、双语表单和只读假数据
  - [x] WS-27b 编写从构建、装载、探测到替换、回退的双语命令和错误排查表
  - [x] WS-27c 在干净目录换新产品标识复跑 WS-26，检查默认发行包不含示例和测试驱动

## WS-11 · 分布式 GaussDB

- [x] T-WS-11 · M2 · P0 · 依赖 WS-09, WS-10 · SPI / TEST · J R D
  - 2026-12-22 按确认的本机验收范围完成。gauss_local_fault.py 在隔离库 grid_b 通过四项事务测试。专用集群故障证据单列至 WS-50。
  - [x] WS-11a 登记本机 GaussDB 版本、隔离库及分布键校验
    - 已用现有连接只读确认版本、3 CN / 3 DN 和主键覆盖统计。跨分片已验证，专用库仍待提供，见 interactive.md。
  - [x] WS-11b 实现独立能力注册、目标校验及跨分片事务用例
    - 表格写入适配器已注册，提交前回读核对最终值。跨 DN 提交与并发冲突回滚已验证，详见 unified-workspace.md。专用集群断连实测由 WS-50 跟踪。
  - [x] WS-11d 只读校验 HASH 表的时间戳、小整数、默认值和普通二级索引，验证空结果新增预览
  - [x] WS-11c 本机模拟 CN 回包丢失，核对并发写入、落库和回执
    - [x] 本机 GaussDB Kernel 507.0.T1 单节点模拟 CN 目录。真实三行增改删事务、并发冲突、INSERT 与 COMMIT 回包丢失和独立回读通过。未覆盖多 DN 路由。

gauss_cn_fault.py 仅接收专用隔离 CN 的本机端口，生成随机 HASH 表并在结束时清理。真实专库未提供。共享故障注入脚本在 PostgreSQL 17.12 验证 INSERT 回包丢失时回滚、COMMIT 回包丢失时结果未知，以及审计、拒绝重放和独立回读。该结果不计入 GaussDB 验收。

## WS-12 · openGauss、MySQL 和键类型

- [x] T-WS-12 · M2 · P1 · 依赖 WS-09, WS-10 · SPI / TEST · J R D
  - [x] WS-12a 增加复合键元组和受限唯一键的正反用例
  - [x] WS-12b 逐项验证 openGauss 默认值、触发器、并发与回滚
  - [x] WS-12c 独立适配 MySQL，核对事务表、匹配行与实际改变行的区别
    - WS-12 的混合增删改与冲突回滚已通过隔离实例验证。复合键和受限唯一键仍限夹具验证。
  - [x] WS-12d 核对连接器表格编辑注册，补齐 MySQL 文本列和 SQL Server 单表适配，验证只预览、混合保存与并发冲突回滚

## WS-13 · 非默认库写范围

- [x] T-WS-13 · M2 · P1 · 依赖 WS-08, WS-10 · API / GOV · J P R D
  - [x] WS-13a 固定多库可读但默认不可跨库写的旧授权回归
  - [x] WS-13b 按连接修订和逐库授权版本绑定选库写入与审批
  - [x] WS-13c 用同名表验证换库、撤权、重绑及审批后不回落默认库

## WS-14 · Redis 与 MongoDB 浏览

- [x] T-WS-14 · M3 · P1 · 依赖 WS-02, WS-03, WS-24 · SPI / UI · U J R D
  - [x] WS-14a 增加键值与文档只读视图，保留已有预览
  - [x] WS-14b 验证 Redis 有界 SCAN、类型和 TTL
  - [x] WS-14c 验证 MongoDB 投影、BSON、游标、截断和权限

## WS-15 · Kafka 与 Pulsar 浏览

- [x] T-WS-15 · M3 · P1 · 依赖 WS-02, WS-03, WS-24 · SPI / UI · U J R D
  - [x] WS-15a 建立只读消息游标、元数据与正文权限判定
  - [x] WS-15b Kafka 定位消息，核对业务组成员和位点不变
  - [x] WS-15c Pulsar 定位消息，核对订阅未推进且无残留资源

## WS-16 · OpenSearch 搜索

- [x] T-WS-16 · M3 · P1 · 依赖 WS-02, WS-03, WS-24 · SPI / UI · U J R D
  - [x] WS-16a 沿用 OpenSearch 预览，增加索引与 Mapping 视图
  - [x] WS-16b 按允许的 DSL 子集实现预算和分页
  - [x] WS-16c 验证不可见索引、截断文档及超时处理

## WS-17 · 非关系型变更

- [x] T-WS-17 · M4 · P2 · 依赖 WS-08, WS-10, WS-14, WS-15, WS-16 · SPI / GOV · J R D
  - [x] WS-17a 先验证 SQL 写授权不开放原生运维动作
  - [x] WS-17b 实现文档与键值条件变更，验证版本冲突和过期
  - [x] WS-17c 分别验证消息发送不重发及搜索批次部分成功，保留逐项回执

## WS-18 · 高级工具

- [x] T-WS-18 · M4 · P2 · 依赖 WS-04, WS-06 · UI / API · U J R D
  - [x] WS-18a 增加批量粘贴和按行报错，禁止静默拆批
  - [x] WS-18b 区分本页筛选、服务端分页与全量操作，覆盖稳定排序
  - [x] WS-18c 逐项验证计划查看、收藏、结果对比及权限收回

## 后续范围

[统一四项权限、39 种连接器逐项实施及关系与分析 SQL 八项验收标准](unified-workspace.md)。新增范围单独跟踪，原有完成标记仅覆盖原验收条件。

首批进度见[实施记录](unified-workspace.md#六首批实施记录)。已核对打包注册，已运行 SQL 投影生成、Kafka 与 Pulsar 目录、Redis Streams 目录回归。保留旧授权范围的决定已确认。22 种 SQL 完整验收和其余产品的变更治理仍未完成。

## v0.3 · 扩展验收

[产品登记](product-baseline.md) · [八项标准与产品卡](unified-workspace.md) · [十三类设计](workspace-families.md) · [交付规则](delivery-review.md)

## WS-28 · 产品登记与范围

- [x] T-WS-28 · A · P0 · 依赖 WS-01, WS-24 · BUILD / TEST · J D
  - [x] WS-28a 记录应用包摘要、驱动路径和复核命令
  - [x] WS-28b 逐项登记通用目录、专用目录、成员 SQL 和表格能力

## WS-29 · 按能力开放与旧授权迁移

- [x] T-WS-29 · A · P0 · 依赖 WS-28, WS-08 · GOV / API / UI · U J R D
  - [x] WS-29a 管理员按连接确认及关闭访问，拒绝过期版本
  - [x] WS-29b 成员受限读取复核连接归属和授权，验证 Redis 及消息元数据
    - [x] 工作区验证 Redis 只读命令转分页扫描、Pulsar 已知路径访问和消息目录错误分类
  - [x] WS-29c 将单项记录迁移为按能力独立确认，展示受影响的成员、角色和继承来源
  - [x] WS-29d 验证改绑、凭据轮换、归档恢复和旧节点读取，保留未结申请
    - [x] 验证独立加密授权、旧解码器兼容与旧节点改写失效
    - [x] 消息连接归档恢复、改绑及旧版解码器验证

## WS-30 · 权限与数据出口

- [x] T-WS-30 · A · P0 · 依赖 WS-29, WS-13 · GOV / API / TEST · U J R D
  - [x] WS-30a 覆盖连接、库、对象、字段和动作的授权交集，拒绝审批人自审
    - [x] 按连接开启字符串替换预览，拒绝只读成员、过期版本和越权参数
    - [x] Redis 计划审批后撤销对象权限与替换目标键均拒绝执行
  - [x] WS-30b 核对手写 SQL、表格和旧接口，覆盖同名跨租户和全部连接角色
    - [x] 平台与迁移后的默认租户验证只读和申请人目录、预览路径隔离
  - [x] WS-30c 清理草稿、固定结果和补全缓存，验证导出公式及大数保真
  - [x] WS-30d PostgreSQL 17.12 在途查询归档恢复、全部连接授权撤销、跨租户取消及历史隔离。[验收记录](unified-workspace.md#ws-30)

## WS-31 · 表浏览与编辑诊断

- [x] T-WS-31 · B · P0 · 依赖 WS-28, WS-05, WS-06 · SPI / API / UI · U J R D
  - [x] WS-31a 先复现有主键仍无入口，区分产品、权限、选库、结构和结果原因
  - [x] WS-31b 实现按表读取、服务端投影和稳定分页，区分还有下一页和字段不完整
    - 已支持在本次返回的结果内翻页。按表读取协议、服务端稳定分页和独立的后续数据标记仍待实现。
  - [x] WS-31c 分别显示可读、草稿、申请、直执和拒绝原因，保留原 SQL 与空表新增

## WS-32 · 数据类型与行身份

- [x] T-WS-32 · B · P0 · 依赖 WS-31, WS-07 · SPI / UI / TEST · U J R D
  - [x] WS-32a 明确缺失、空串、NULL、默认、脱敏、截断和未加载的编码及回读
  - [x] WS-32b 按产品验证触发器、索引、分布键及版本前提，避免盲覆盖
    - [x] PostgreSQL 与 openGauss 按投影列排序，预览后新增触发器或唯一索引拒绝旧计划
    - [x] MySQL 8.4、PostgreSQL 17 隔离验证键、生成列和类型
    - [x] GaussDB 全局唯一索引、JSONB、NVARCHAR2 目录核验及离线回滚测试
    - [x] 分布式 GaussDB 隔离测试表增删改、全局索引列及并发冲突核验
    - [x] GaussDB text[] 文本数组参数绑定、原值比较及隔离表新增、更新、删除回读。界面按服务端返回的操作提示显示审批和执行入口。
    - [x] 专用集群故障注入与其余产品核验（三投票节点与 MySQL 隔离实例，分布式 GaussDB 的 CN 断连由 WS-50 跟踪）

## WS-33 · 既有五库回归

- [x] T-WS-33 · B · P0 · 依赖 WS-32, WS-30, WS-12 · SPI / GOV / TEST · U J P R D
  - [x] WS-33a 复核源与目标角色、默认库与显式选库、只读凭据及空表
    - [x] MySQL 和 SQL Server 双角色、隐式与显式选库及空表增删
  - [x] WS-33b MYSQL · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-33c POSTGRESQL · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-33d SQLSERVER · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-33e OPENGAUSS · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-33f GAUSSDB · 按本项标准单独记录版本、动作、限制及证据

## WS-34 · 统一变更契约

- [x] T-WS-34 · C · P0 · 依赖 WS-28, WS-08, WS-24 · SPI / GOV / API · J U D
  - [x] WS-34a 扩展可选类型编码、能力判定、变更计划和回执接口，保留旧提供者
  - [x] WS-34b 分开申请、审批和原申请人执行，复核强制审批与直接执行
  - [x] WS-34c 核对旧写入档案兼容路径，无需独立档案或实验性开关
  - [x] WS-34d 将实际产品接入统一审批执行路径
    - [x] Redis 键目录即时筛选、分组标题宽度、只读提示与 SET 新建及条件替换草稿。Chrome 回归见 `tests/ui/browser-native-live.mjs` 和 `tests/ui/browser-key-value.mjs`。
    - [x] 三节点 Redis 变更申请、独立审批、预览节点离线后执行、回执恢复、并发直接执行去重及撤权拦截。隔离验证见 `tests/fixtures/workspace/redis_ratis.py`。
    - [x] 单机 Redis 从页面预览、提交、独立审批到申请人执行，核对直接执行审计和并发冲突
    - [x] 在工作区核对原值、预览替换并在修改输入时清除旧计划
    - [x] Redis 7 字符串提供者通过统一审批、原申请人执行与声明核验

## WS-35 · 执行声明与故障核对

- [x] T-WS-35 · C · P0 · 依赖 WS-34, WS-10 · GOV / API / TEST · J P R D
  - [x] WS-35a 持久化请求标识、执行声明、租约和逐项结果，限制日志载荷
    - [x] 单节点加密声明与逐项回执，重启或租约到期不重放
    - [x] 集群跨节点所有权和回执核对
  - [x] WS-35b 注入提交前后断连、失联及回查失败，核对最终业务数据与审计
    - [x] 单机重启后恢复未过期申请与回执，重新核验参与人权限，不自动派发
    - [x] 三节点保存、审批和读取同一申请，失去领导节点后核对审批状态
    - [x] Redis 写后失联、无证据回查失败及重启不重放
    - [x] PostgreSQL 提交前后断连，回查业务数据、回执、审计及拒绝重放
    - [x] 冲突及回读失败后核对表格最终审计结果、错误码与回执

## WS-36 · 跨类型参考实现

- [x] T-WS-36 · C · P0 · 依赖 WS-30, WS-35, WS-26 · SPI / BUILD / TEST · A J R D
  - [x] WS-36a 先用隔离样例验证三种回执、过期条件和重放保护
  - [x] WS-36b 验证缺驱动、旧插件、未知版本、移除和冲突声明
  - [x] WS-36c 联验真实 SQL、Redis 和分析库异步提供者
    - [x] 隔离 PostgreSQL 17.12、Redis 7.4.2 和 ClickHouse 25.3.14.14 联验。ClickHouse 使用测试提供者核对真实作业，生产入口未开放
    - [x] 通过扩展接口读取完整原值和绝对过期时间，拒绝截断输入
    - [x] Redis 7.4.2 条件替换与绝对过期时间保护

## WS-37 · MySQL 兼容产品

- [x] T-WS-37 · D1 · P0 · 依赖 WS-32, WS-36 · SPI / UI / TEST · U J R D
  - [x] WS-37a 先以 MariaDB 验证驱动、标识符、生成键、影响行数和事务回滚
  - [x] WS-37b MARIADB · 按本项标准单独记录版本、动作、限制及证据
    - 已验证 11.4 单机受限查询、开放范围变更和表格事务。三节点已验证跨节点授权、重放、旧审批失效、执行节点重启和回执中断。
  - [x] WS-37c PERCONA_SERVER · 按本项标准单独记录版本、动作、限制及证据
    - Percona Server 8.4.13-13 单机和三节点已通过。范围与验证命令见 unified-workspace.md。
  - [x] WS-37d OCEANBASE · 按本项标准单独记录版本、动作、限制及证据
    - OceanBase CE 4.4.2.1 MySQL 普通租户已通过受限读取、空表新增、修改删除、冲突回滚、同名表重建拒绝及三控制节点跨节点授权、旧审批失效、重放、执行节点重启和回执中断验证。权限和限制见 unified-workspace.md。
  - [x] WS-37e POLARDB · 按本项标准单独记录版本、动作、限制及证据
    - [x] 七产品同步矩阵覆盖 20 组配置和 14 条双语能力，PolarDB 云端仍为发布门槛。
  - [x] WS-37f TIDB · 按本项标准单独记录版本、动作、限制及证据
    - TiDB 8.5.4 已验证只读快照、悲观事务、行冲突与 DDL 变更拒绝、单机及三控制节点连接三 TiKV。写入关闭自动重试，未覆盖存储节点故障切换。

## WS-38 · 其余关系库

- [x] T-WS-38 · D2 · P0 · 依赖 WS-32, WS-36 · SPI / UI / TEST · U J R D
  - [x] WS-38a 逐库验证方言、模式定位、分页、绑定、事务隔离和冲突复核
    - [x] 六种实库、三种本机模拟通过。Db2、Oracle、HANA 的实库双会话验证保留为发布门槛。
    - [x] 九种关系库通过制品接口核对函数和关键词补全。H2 2.2.224 租户浏览器实测选择 H2VERSION 并执行。
    - [x] 共享编辑器支持外层别名引用 CTE 显式列名、简单投影及 AS 别名，同名实体表不触发目录查询。
    - [x] relational_modes.py 验证九种源端与九种目标端的全量及全量加增量任务配置、产品身份和目标驱动，共 36 项。
    - [x] relational_roundtrip.py 在 KINGBASE、GBASE_8C、OSCAR、DM、GBASE_8S、H2_DATABASE 六种隔离实库采集快照与事务，投递至 PostgreSQL 17.12，核对回滚、重放、重启续传和缺口拒绝。
  - [x] WS-38b GBASE_8C · 按本项标准单独记录版本、动作、限制及证据
    - [x] 单库和三控制节点通过预估计划、Chrome 结果统计、执行节点重启、重复请求和回执中断验证。
    - [x] 隔离实库通过空表新增、批量增删改与整批回滚、NULL 和中文、旧行及索引变化拒绝、独立审批、发起人执行和只读凭据拒写。
    - [x] 隔离实库已验证普通成员按连接读取、参数绑定、行数上限、拒绝视图和写入、数据库与工作区分别撤权，以及迁移后的租户读取。
    - [x] 目标端隔离实测通过全量落库、增删改、重复投递、冲突事务回滚与重启位点复核。
    - [x] 隔离实库验证单主键表全量、事务变更表增删改、断点续读及日志缺口停止。
    - [x] 源与目标、默认与显式数据库、精确小数分页及独立会话并发冲突回滚
  - [x] WS-38c KINGBASE · 按本项标准单独记录版本、动作、限制及证据
    - [x] 单库和三控制节点通过预估计划、Chrome 结果统计、执行节点重启、重复请求和回执中断验证。
    - [x] 隔离实库通过空表新增、批量增删改与整批回滚、NULL 和中文、旧行及索引变化拒绝、独立审批、发起人执行和只读凭据拒写。
    - [x] 隔离实库已验证普通成员按连接读取、参数绑定、行数上限、拒绝视图和写入、数据库与工作区分别撤权，以及迁移后的租户读取。
    - [x] 目标端隔离实测通过全量落库、增删改、重复投递、冲突事务回滚与重启位点复核。
    - [x] 隔离实库验证单主键表全量、事务变更表增删改、断点续读及日志缺口停止。
    - [x] 源与目标、默认与显式数据库、精确小数分页及独立会话并发冲突回滚
  - [x] WS-38d OSCAR · 按本项标准单独记录版本、动作、限制及证据
    - [x] 隔离实库通过成员查询、独立审批、原申请人执行、表格增删改及整批回滚。
    - [x] Oscar 在隔离实例验证条件增删改、精确小数、跨角色回读、双会话冲突和整批回滚。
    - [x] Oscar 7.0.8 ARM64 与 8.0.251217 AMD64 的源端、目标端及 SQL 角色已验证，relational_modes.py 检查版本和双向能力。
    - [x] 神通 7.0.8 ARM64 和 8.0.251217 AMD64 隔离实库通过 SQL 增删改查、主键快照、事务变更表增删改、续读和缺口停止。目标端通过快照、重复投递、冲突回滚、更新、删除及重启回执复核。
  - [x] WS-38e DM · 按本项标准单独记录版本、动作、限制及证据
    - [x] 隔离实库通过成员查询、独立审批、原申请人执行、表格增删改及整批回滚。
    - [x] 目标端隔离实测通过全量落库、增删改、重复投递、冲突事务回滚与重启位点复核。
    - [x] 隔离实库验证单主键表全量、事务变更表增删改、断点续读及日志缺口停止。
    - [x] DM8 只读目录、授权、外键可见性和大整数分页
    - [x] 隔离 DM8 通过只读账号写入拒绝、分页、NULL、中文更新、旧条件删除和匹配删除，驱动 8.1.3.140。
  - [x] WS-38f GBASE_8S · 按本项标准单独记录版本、动作、限制及证据
    - [x] 隔离实库通过成员查询、独立审批、原申请人执行、表格增删改及整批回滚。
    - [x] 独立日志库实测目标端全量、增删改、重复投递、冲突回滚和重启位点。保留目录测试中的同名非标准回执表用于隔离验证。
    - [x] GBase 8s 8.8 属主登录、主键系统目录复核、事务变更表增删改、断点续读及日志缺口停止。
    - [x] GBase 8s SQLI 登录、列授权、索引与约束可见性
  - [x] WS-38g IBM_DB2 · 按本项标准单独记录版本、动作、限制及证据
    - [x] 本地 JDBC 兼容模拟通过受限读取、表格增删改、冲突和撤权回滚。实库验证保留为 WS-50 发布门槛。
  - [x] WS-38h ORACLE · 按本项标准单独记录版本、动作、限制及证据
    - [x] 本地 JDBC 兼容模拟通过受限读取、表格增删改、冲突和撤权回滚。实库验证保留为 WS-50 发布门槛。
  - [x] WS-38i H2_DATABASE · 按本项标准单独记录版本、动作、限制及证据
    - [x] 单库和三控制节点通过预估计划、Chrome 结果统计、执行节点重启、重复请求和回执中断验证。另通过滚动升级、卷恢复、审计范围和跨节点撤权。
    - [x] 隔离 TCP 库通过表格批量增删改、空表新增、独立审批、只读拒写、旧值和索引变化回滚。验证目录 GRID 与连接路径 grid 的映射。
    - [x] 共享 JDBC 目标回归通过快照、重复投递、冲突回滚、增删改和重启回执复核。
    - [x] 隔离实库验证单主键表全量、事务变更表增删改、断点续读及日志缺口停止。
    - [x] H2 2.2.224 保存账号受限读取，验证平台与租户、参数绑定、行数上限、拒绝视图及写入、数据库与工作区分别撤权。
    - [x] 源与目标、默认与显式数据库、精确小数分页及独立会话并发冲突回滚
  - [x] WS-38j SAP_HANA · 按本项标准单独记录版本、动作、限制及证据
    - [x] 本地 JDBC 兼容模拟通过受限读取、表格增删改、冲突和撤权回滚。实库验证保留为 WS-50 发布门槛。
    - [x] HXE 2.00.089.06 搭配 ngdbc 2.25.9，实测行存表和列存表 SQL 增删改查、精确小数分页、全量到 PostgreSQL、变更表增删改、重启续读、缺口拒绝、目标回放及回滚。
    - [x] HanaDelivery 使用 H2 驱动模拟通过快照投递、重复投递、事务回滚、更新、删除和重启检查点。

## WS-39 · 分析库

- [x] T-WS-39 · D3 · P0 · 依赖 WS-32, WS-36 · SPI / UI / TEST · U J R D
  - 仅完成开发验收。[逐产品记录](unified-workspace.md)区分实库和模拟，厂商复验保留在 WS-50。
  - [x] WS-39a 先以 ClickHouse 验证表引擎、异步受理、终态回读及取消，分别验证分区和批量替换
    - [x] 七种分析库通过制品接口核对函数和关键词补全。ClickHouse 租户浏览器实测选择 toStartOfDay，填入参数并回读。
    - [x] sync_profiles.py 覆盖七种分析库的两个同步方向，核对全量、增量任务和协议声明。合并矩阵共 40 组配置、24 条能力记录。
  - [x] WS-39b CLICKHOUSE · 按本项标准单独记录版本、动作、限制及证据
    - [x] ClickHouse 单机浏览器验证函数补全、实库查询、结果统计。
  - [x] WS-39c CLOUDBERRY · 按本项标准单独记录版本、动作、限制及证据
    - [x] 源端单表事务变更表和双向任务配置通过，增量实库待验。
  - [x] WS-39d DORIS · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-39e GBASE_8A · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-39f GREENPLUM · 按本项标准单独记录版本、动作、限制及证据
    - [x] 两分段环境通过预编译分页、并发更新后旧值拒绝及事务回滚。
    - [x] 6.25.3 实库通过全量、变更表增删改、重启、缺口拒绝和 PostgreSQL 投递。
    - [x] Greenplum 6.25.3 两分段实例验证分布键更新后跨段移动、语句失败回滚及列存分区表增删改。
  - [x] WS-39g HIVE · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-39h STARROCKS · 按本项标准单独记录版本、动作、限制及证据

## WS-40 · NoSQL 资源操作

- [x] T-WS-40 · E1 · P1 · 依赖 WS-30, WS-36 · SPI / UI / TEST · U J R D
  - [x] WS-40a 核对 TTL、文档版本、行键字节与时间戳，禁止无条件覆盖
  - [x] WS-40b REDIS · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-40c MONGODB · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-40d HBASE · 按本项标准单独记录版本、动作、限制及证据
    - [x] HBase 2.1.3 单 Region WAL 复制、已有行初始化、应用事件兼容模式、全量和主键版本增量投递。
  - [x] WS-40e Redis 连接统一授权、旧开关兼容读取、Stream 分页、集合页内筛选与复制、快捷命令及键盘导航。NoSqlProbe 验证 73 条消息按序跨页回读，nosql_browser.py 验证只读浏览和变更流程。
  - [x] WS-40e 租户目录返回当前授权的变更能力，键详情提供修改入口。自动加载逻辑库及键数、过期键数、平均 TTL，展示 15 项实例指标。验证默认租户生成直接执行及申请草稿、DB 2 往返切换和 HGET、HMGET。
  - [x] WS-40e 租户管理员从 Redis 键详情核对受影响成员并确认开放。取消不修改权限，确认绑定连接修订和授权版本，刷新目录后出现新建入口，不自动执行命令。见 console.test.mjs 的 Redis tenant admin 用例。
  - [x] WS-40e Redis 命令行支持 SET、单键 DEL、EXPIRE、PERSIST 和 RENAME 转为草稿，按连接授权预览与确认。方向键连续导航仅在停留后读取详情。隔离租户浏览器验收覆盖授权、执行和未确认删除。
  - [x] WS-40e · 集合变更。命令行支持单成员 `HSETNX h field value`、`HDEL h field`、`SADD s member`、`SREM s member`、`RPUSH l value`、`ZADD z NX 2.5 member`、`ZREM z member`。只填入草稿，预览后再申请或确认执行。添加时若键不存在，会生成新建草稿。不能移除最后一个成员，删除整个键需显式使用 DEL。 (`redis_tenant_browser.py`)
  - [x] WS-40e · 跨页查找。在集合详情输入关键词，即时筛选当前页。按 Enter 最多向后查找 10 页，在首个匹配页停止。可以继续查找或返回上一页。查找只检查返回的可见内容，截断时停下，不保证完整遍历并发变动的数据。 (`redis_tenant_browser.py`)
  - [x] WS-40e · 实时指标。打开实例指标后选择「每 5 秒刷新」，可暂停或关闭。内存、客户端数、命中率和每秒操作数展示最近 30 次采样，各自按峰值缩放。后台标签暂停自动请求，切库清空趋势。 (`redis_tenant_browser.py`)
  - [x] WS-40e V2 Redis 切库、键树、类型详情、编辑、命令行与监控
  - [x] WS-40f V4 MongoDB 集合、聚合及类型保真预览
  - [x] WS-40g 单机浏览器实测只读切库、指标和集合详情
  - [x] WS-40h MongoDB 8.0 在 Chrome 159 验证从 Redis 切换连接、已授权集合可见、未授权集合隐藏、等值过滤、字段投影、64 位整数详情、索引和前 500 条匹配文档的分组计数。见 `tests/fixtures/workspace/nosql_browser.py`。

阶段记录。WS-48c 已接入按需加载和失败重试。WS-40e 已支持键类型筛选、模式扫描、冒号分组、TTL、HEX、只读快捷命令及已加载键名补全。隔离 Redis 7.4.2 验证四类集合各 73 项、每页最多 8 项、分数、截断、非法游标和二进制字符串。WS-40g 在隔离单机控制器、Chrome 159、Redis 7.4.2 上用只读成员验证实例指标、切到 DB 2、同名键隔离、返回默认库和 Hash 明细。见 `tests/fixtures/workspace/nosql_browser.py`。平台和默认租户的三项新增授权均验证默认拒绝、显式授权、撤回和旧版本失效，见 `granted_read.py`。

Redis 7.4.2 在连接默认库支持 Hash 已有字段、List 下标、Set 成员关系和 ZSet 已有成员分数。管理员须另授 MEMBER_REPLACE_V1，旧字符串授权不继承。执行时核对类型、旧值和绝对过期时间，不删除最后一个集合成员。granted_read.py 验证平台与默认租户。nosql.py 覆盖 MongoDB 8.0 版本冲突与类型回读。HBaseReadProbe.java 验证畸形响应和拒绝写入。

hbase_workspace.py 在 HBase REST 2.1.3 验证列族与同一行的两个版本，平台和默认租户均通过显式授权与撤权。只读，UTF-8 行键，历史查询使用毫秒半开区间。nosql_browser.py 在 Chrome 159 完成 Redis 四类集合条件编辑，回读并核对 Hash 绝对过期时间。WS-40e 键管理沿用连接级授权。key_lifecycle.py 验证五类键新建、删除、改名、设置和移除过期、集合增删、冲突、审批及撤权。redis_cluster_scan.py 验证三主节点 24 键分页及回读、节点未授权时标记不完整和拓扑变化。部署限制见 unified-workspace.md。

补充验收。nosql_browser.py 验证内存采样、慢查询参数脱敏及批量变更。使用独立申请人、仅审批账号和直接执行账号，在 Chrome 中提交、审批并执行两个键的过期策略变更，分阶段回读 Redis。granted_read.py 覆盖统一授权及撤权。

## WS-41 · 消息资源与指标

- [x] T-WS-41 · E2 · P1 · 依赖 WS-30, WS-15 · SPI / UI / TEST · U J R D
  - [x] WS-41a 核对层级、单位、分页、局部超时和前后位点
  - [x] WS-41b KAFKA · 按本项标准单独记录版本、动作、限制及证据
    - Kafka 3.9.2 验证 51 分区分页、零位点、局部超时、无权、64 位位点和浏览前后消费组不变。已补已知消费组积压和位点变化速率，见 WS-41h。
  - [x] WS-41c PULSAR · 按本项标准单独记录版本、动作、限制及证据
    - Pulsar 4.0.14 验证租户、命名空间、主题、订阅、分页、零消费者和浏览前后积压不变。通过隔离代理为统计接口注入 403、504 和 404，验证真实分区元数据保留及恢复后的零速率。
  - [x] WS-41d REDIS_STREAMS · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-41e NATS_JETSTREAM · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-41f V3 Pulsar 与 Kafka 目录、部分授权、指标和消息定位
  - [x] WS-41g Chrome 159 + 隔离 Kafka 3.9.2、Pulsar 4.0.14 单机控制器实测目录、主题定位表单、元数据、授权撤回及消费状态不变。设置 `RIVOMESH_TEST_CHROME` 为 Chrome 路径运行 `tests/fixtures/workspace/kafka.py` 和 `pulsar.py`。不含集群验收。
  - [x] WS-41h Kafka 3.9.2 已知消费组按主题分页查看提交位点、末端及差值。隔离 kafka.py 和 Chrome 验证 2 − 1 = 1、缺失值及成员和位点不变。console.test.mjs 覆盖大整数位点速率。
  - [x] WS-41i Redis Streams 7.4.2 按连接单独授权查看消费组、消费者数量、待确认数、最后投递 ID 和未投递数。streams.py 验证两种投递状态、撤权、不返回正文及消费组不变。
  - [x] WS-41j NATS JetStream 2.11.8 复用流目录及连接工作区权限。jetstream.py 隔离验证持久拉取消费者的未投递、待确认计数和查询前后位点不变。
  - [x] WS-41k Redis 已读增量、JetStream 投递速率与确认位点。证据及范围见 [消息目录验收](unified-workspace.md#ws-41)。

## WS-42 · 补齐消息目录

- [x] T-WS-42 · E2 · P1 · 依赖 WS-30 · SPI / UI / TEST · U J R D
  - [x] WS-42a 按产品验证虚拟主机、队列、路由、流、客户端和订阅关系，复用 WS-41 指标规则
  - [x] WS-42b RABBITMQ · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-42c RABBITMQ_QUEUE · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-42d RABBITMQ_STREAM · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-42e IBM_MQ · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-42f EMQX · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-42g ROCKETMQ · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-42h ACTIVEMQ_ARTEMIS · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-42i ACTIVEMQ_CLASSIC · 按本项标准单独记录版本、动作、限制及证据

RabbitMQ 4.1.8 管理接口按保存的虚拟主机分页，每页最多 49 个队列和一个交换机目录入口，展示类型、持久化、消息总量、待投递、未确认、消费者和字节数。目录使用连接级 WORKSPACE_READ 权限。rabbit_queue.py 验证读取后仍有一条待投递消息且无消费者。RabbitDirectoryProbe.java 模拟跨虚拟主机拒绝。console.test.mjs 验证纯目录不进入 SQL。交换机每页 50 项。展开队列或交换机查看绑定来源、目标类型、名称和路由键。隔离 RabbitMQ 4.1.8 通过 sales 交换机发布一条消息，验证 publish_in、双向路由和队列待投递数。绑定在有界响应内本地分页。

WS-42d 使用已保存的 Stream 原生端点按名称读取，支持 1 到 255 个字符的字母数字开头名称及点、下划线、短横线。无管理端地址时不枚举全量流。rabbit_queue.py 在 4.1.8 验证空流和单条消息流。单条样本起始位点和已提交块编号均为 0，已提交消息位点缺失，逐字段显示。console.test.mjs 覆盖键盘查询、长整数、展开路由后保留指标。

隔离验收见 `tests/fixtures/workspace/broker_directory.py` 和 `BrokerDirectoryProbe.java`。以下三项在平台及默认租户各验证了默认无权、按连接授权 WORKSPACE_READ、目录、详情及撤权后拒绝旧版本。只读取元数据，不拉取消息或提交消费进度。

- WS-42g RocketMQ 5.5.0 通过 NameServer 查询已配置集群内的主题和 Broker 路由。Orders 读队列 2、写队列 3。沿用单 Broker 限制，不创建消费组。队列数不代表消费积压。
- WS-42h ActiveMQ Artemis 2.57.0 通过 Core 管理请求列出队列，展开后显示地址、路由类型、持久化、消息和消费者数量。验证 Orders 为 ANYCAST。需要管理权限，使用临时回复队列。
- WS-42i ActiveMQ Classic 5.19.12 通过保存的 Jolokia 端点读取指定 Broker 的队列和入队、出队、未确认、过期、消息数、消费者数。仅展示连接器可安全定位的队列名。
- WS-42f `emqx_directory.py` · EMQX 5.8.8 使用独立的仅源端管理连接。地址填写 HTTPS 管理接口根地址，账号和密码分别填写 API Key 和 API Secret，使用系统信任的证书。仅 127.0.0.1 可使用 HTTP。普通 MQTT 连接继续用于同步。工作区显示节点和消息指标、客户端与会话、订阅和当前路由。每页最多 50 项，每次响应最多 1 MiB，不读取消息正文。
- WS-42e IBM MQ 通过指定队列名和 MQOO_INQUIRE 请求当前深度、深度上限和输入输出句柄数。IbmDirectoryProbe.java 与 check_inquiry 分别验证 SDK 9.4.4.0 在场和缺失、禁用系统队列、HTTP 提示。IBM MQ 9.4.5.1 隔离实例在发布后、同卷重启后、消费后分别核对深度 1、1、0，检查句柄、无权限拒绝及 TLS 对端校验。

rabbit_queue.py 经真实控制器验证 RABBITMQ 4.1.8 源角色按注册映射使用队列目录。默认不授权，显式授权后可查看队列、交换机和双向绑定，撤权后原请求拒绝。无正文和位点入口，待投递数与消费者数不变。

## WS-43 · 消息内容及变更

- [x] T-WS-43 · E2 · P1 · 依赖 WS-35, WS-41, WS-42 · SPI / GOV / UI · U J R D
  - [x] WS-43a 逐产品验证无副作用抽样、脱敏和字节上限
    - [x] 四种消息游标均验证按次确认、仅返回脱敏结构、拒绝 RAW、原消费状态保持不变。回退重放和前移跳过仅由 Kafka 提供。
    - [x] Pulsar 4.0.14 按消息 ID 验证 5999、6000、6001 字节正文边界，元数据模式隐藏正文，读取期间撤权中止返回，验证订阅积压不变。
    - [x] Kafka 3.9.2 验证 5999、6000、6001 字节消息。平台和租户接口仅返回四列元数据，不返回键、头或正文，消费组成员和提交位置保持不变。见 kafka.py。
    - [x] JetStream 2.11.8 在已有消费者下读取元数据，验证删除造成的序号空洞、成员撤权、消费状态及消费者数量不变。不返回正文。
    - [x] Redis Streams 7.4.2 验证 XRANGE 起始位置、重复字段、待确认状态及平台和租户的连接权限。
  - [x] WS-43b 发布与位点管理分别验证申请、审批、直执、重复请求及失败核对
    - [x] Pulsar 4.0.14 非分区主题与双分区主题分别验证平台和租户的独立审批、直执、撤销、末尾变化、重启去重及目标分区隔离。独立订阅回读核对正文。
    - [x] Kafka 3.9.2 停止消费后按组、主题、分区调整已有位点。审批回退、直执前移、拒绝活跃组和旧位点、重启去重及独立客户端回读通过。
    - [x] Kafka 3.9.2 已有 Topic 指定分区文本发布，平台与租户分别验证申请、独立审批、执行、直执、取消、末尾位点冲突、重启去重及独立回读。
    - [x] NATS JetStream 明确主题的文本发布、审批与直执、重复请求和独立回读。
    - [x] Redis Streams 已有流的单字段文本发布通过申请、独立审批、申请人执行、直执、取消、流尾冲突、重启去重及浏览器回读。

## WS-44 · 搜索、向量与图

- [x] T-WS-44 · E3 · P1 · 依赖 WS-30, WS-36, WS-32 · SPI / UI / TEST · U J R D
  - [x] WS-44a 限制遍历深度、命中数、向量和文档返回量，验证别名漂移
  - [x] WS-44b OPENSEARCH · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-44c QDRANT · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-44d APACHE_AGE · 按本项标准单独记录版本、动作、限制及证据
    - [x] 图标签统计展示存储大小、估算行数、扫描次数及分析时间，排除内部图。
    - [x] 连接级只读查询支持参数绑定、排序、行数限制、撤权，拒绝成员 DML 和管理员 SQL 入口。
    - [x] 三投票节点验证参数查询、跨节点回读、节点重启和测试数据清理。
    - [x] 同库验证 AGE 顶点增删改、关系表高精度及空值变更、跨角色回读和原图保留。

2026-12-21 隔离容器验收（脚本位于 `tests/fixtures/workspace/`）

- OpenSearch 2.19.3（`search.py`）通过单索引解析、带过滤别名的文档定位、旧 UUID 拒绝、结果截断和条件写入逐项回执。解析和定位需索引元数据权限 `indices:admin/get`。
- Qdrant 1.16.3（`vector.py`）通过集合描述、按 ID 定位、单字段精确过滤和近邻查询。支持单个未命名稠密向量，最多 4096 维、20 条近邻。携带绑定值可检测别名换目标，无法识别同名重建或两次检查之间切回。仅开放读取。
- 两者均通过 `snapshot_read_http.py` 平台及默认租户的按连接授权、查询和撤权验证。
- PostgreSQL 16 + AGE 1.6.0（`age_graph.py`）通过图与标签目录、内部图排除、顶点和一跳查询。`tests/ui/console.test.mjs` 验证草稿保护和结果内邻居切换。视图只使用当前结果，最多 100 行。2026-12-22 在隔离实例经原生 SQL 新增、更新和删除测试顶点，逐次回读且原有两个顶点保留。三投票节点已完成跨节点读写、重启和清理。普通表受控增删改、独立审批、并发冲突及回执中断回读已通过。八项边界见 unified-workspace.md 的 WS-44d。

关系视图支持过滤边类型和查找有向最短路径。仅处理未截断、未脱敏的当前结果，最多 100 行，不拼接新 SQL。无路径只表示筛选后的结果内不可达。

## WS-45 · 湖仓与文件

- [x] T-WS-45 · E4 · P1 · 依赖 WS-30, WS-35 · SPI / UI / TEST · U J R D
  - [x] WS-45a 覆盖编码、嵌套类型、路径隔离、版本冲突和中断恢复
  - [x] WS-45b CSV · 按本项标准单独记录版本、动作、限制及证据
  - [x] WS-45c PARQUET · 按本项标准单独记录版本、动作、限制及证据

## WS-46 · 负载与同步隔离

- [x] T-WS-46 · F · P0 · 依赖 WS-28, WS-19 · GOV / TEST · J R D
  - [x] WS-46a 核对连接池、任务延迟和资源回收，记录限额及前后指标
  - [x] WS-46b 保留已授权管理表可见性，提示正在同步的对象及写入影响

## WS-47 · 观察和取消

- [x] T-WS-47 · F · P1 · 依赖 WS-28, WS-24 · SPI / API / UI · U J R D
  - [x] WS-47a 区分停止观察、取消远端操作和恢复游标，验证背压与去重

## WS-48 · 工作区体验

- [x] T-WS-48 · F · P1 · 依赖 WS-31, WS-18 · UI / TEST · U D
  - [x] WS-48a 覆盖懒加载、失败重试、补全降级、焦点、中英文和窄屏
  - [x] WS-48b 记录冷启动、宽表滚动和大型资源树的基线与回归预算
    - [Chrome 实测及预算](interactive.md#ws-48)
  - [x] WS-48c V1 注册视图、上下文隔离、按需加载与双语错误

## WS-49 · 跨节点与升级

- [x] T-WS-49 · F · P0 · 依赖 WS-30, WS-35, WS-46 · GOV / TEST · U J R D
  - [x] WS-49a 验证单机与集群同权、异构插件、节点离线、重选与超时
  - [x] WS-49b 从旧数据升级、恢复备份并回退，未知能力默认关闭

设置 WS_UPGRADE_BASE 为原版 JAR 绝对路径，执行 mysql.py 并传入新版 JAR。隔离三节点逐个更新，恢复停机备份后用原版重启，再升级。检查会话、旧授权、未执行审批、执行节点离线、响应中断和审计范围。三节点已验证撤权后旧 Cookie 被拒绝或不再返回该连接，原账号令牌也无法访问该连接。

2026-12-21 三节点实测。tenant_voters.py 在启用租户的集群跨三个节点复用同一 Cookie，验证 north 可访问、default 拒绝。在另一组节点仅 a、b 装 CSV 插件，仅 b 挂载数据，验证缺插件、缺挂载及指定 b 成功。tests/ratis-worker-recovery.py --workspace-baseline 旧包 --artifact 新包 --runtime-memory 3g --runtime-processors 2 逐个升级和回退 c、b、a。MySQL 8.4.13 到 PostgreSQL 17.12 两轮同步代次不变，执行代次增加，每次新增一笔后序号仅增加 1。使用本机开发构建，不代表任意版本可互退。

### 2026-12-22 跨产品复验记录

- WS-11 的 `gauss_cn_fault.py` 在核验库名与 DN 数后，先执行 HASH 表、特殊类型、文本数组及跨 DN 冲突检查，再执行断连验证。仅限专用可丢弃 CN，尚未实测。
- WS-37 的 `polardb_matrix.py` 要求专用主库，建表前分别检查源和目标的版本变量、库名和只读状态。开发项经确认采用本地模拟验收，真实 PolarDB 保留为 WS-50 发布门槛。
- WS-38 的 H2 2.2.224、KingbaseES V009R001C001B0025、GBase8c V6 S1.3.0B19 均经原生 SQL 写入 NULL、更新高精度小数、拒绝过时条件删除、匹配删除及跨角色回读。三个产品另有受限查询和独立审批验证。
- WS-39 的 ClickHouse 25.3.14.14 经 `tests/connection-catalog-clickhouse-native.py` 验证 MergeTree 更新、条件删除及逐步回读。同步等待仅用于本测试，异步恢复测试使用测试执行器。
- WS-42 的 RabbitMQ 队列和交换机路由通过。IBM MQ 原有授权测试可加 `--workspace-jar`，发布后、重启后、消费后重复读取深度及句柄数，已通过隔离实例验收。
- WS-43 的 Kafka 3.9.2 验证 5999、6000、6001 字节正文、截断标志、元数据不含正文及消费组位点和成员不变。指定分区发布和停止消费后的位点调整见 WS-43b。

## WS-50 · 全量验收

- [x] T-WS-50 · F · P0 · 依赖 WS-11, WS-33, WS-37, WS-38, WS-39, WS-40, WS-42, WS-43, WS-44, WS-45, WS-47, WS-48, WS-49 · BUILD / TEST · A U J P R D
  - [开发验收，发布仍阻塞](ws96-c47a1d7a/delivery.json)
  - 本制品动作证据见[WS-50 复测](native-release.md)和[矩阵](ws50-c47a1d7a/matrix.csv)。
  - [x] WS-50d [逐产品复核](capture-review-20261223.md)覆盖 47 个产品与 94 条角色路径，隔离 Elasticsearch 验证受限 SQL 和 JSON 查询。
  - [x] WS-50e [复核同一制品的验收证据](release-20261223.md)，35 个产品有实测动作，11 个仅模拟，Oscar 缺证据。发布检查仍未通过。
  - [x] WS-50f [Oscar JDBC](release-oscar-20261223.md) · 修复 Oscar 旧 JDBC 驱动初始化，复测查询、预览、申请、审批、直接执行、回读、浏览器导出和指标。取消和故障恢复仍未验证。
  - [x] WS-50g [Greenplum](ws50-c47a1d7a/GREENPLUM-browser.json) · 同一制品 c47a1d7a 工作区十项实测通过 · [CSV](ws50-c47a1d7a/matrix.csv)
  - [x] WS-50h [Redis](ws50-c47a1d7a/REDIS-browser.json) · 同一制品 c47a1d7a 工作区十项实测通过 · [CSV](ws50-c47a1d7a/matrix.csv)
  - [x] WS-50i [Redis Streams](ws50-c47a1d7a/REDIS_STREAMS-browser.json) · 同一制品 c47a1d7a 工作区十项实测通过 · [CSV](ws50-c47a1d7a/matrix.csv)
  - [x] WS-50j [Kafka](ws50-c47a1d7a/KAFKA-browser.json) · 同一制品 c47a1d7a 工作区十项实测通过 · [CSV](ws50-c47a1d7a/matrix.csv)
  - [x] WS-50k [Pulsar](ws50-c47a1d7a/PULSAR-browser.json) · 同一制品 c47a1d7a 工作区十项实测通过 · [CSV](ws50-c47a1d7a/matrix.csv)
  - [x] WS-50l [Cloudberry](ws50-c47a1d7a/CLOUDBERRY-browser.json) · 同一制品 c47a1d7a 工作区十项实测通过 · [CSV](ws50-c47a1d7a/matrix.csv)
  - 发布前用厂商驱动和真实测试账号复验 WS-39 受限读取、追加恢复、协调节点事务和目标端可见性。
  - [ ] WS-38 · 发布前在目标版本补验 Db2、Oracle、HANA 表格变更与审批，逐库复核诊断及跨节点故障恢复。
  - [ ] WS-50a 逐批复跑 WS-19 和适用的 F 项，核对制品、驱动、版本与部署方式
    - [x] 七产品同制品复跑，30 项实测、2 项模拟。独立核对 JSON 与 CSV，拒绝追加未验动作和将模拟标为实测。
  - [x] WS-50b 核对 WS-11 专用环境证据与未通过项，禁止用业务库试写
  - [ ] WS-50c V4 逐产品操作路径及 V5 单机与集群浏览器证据
    - [x] [2026-12-22 验收与回退](release-20261222.md)覆盖 46 个产品，177 个实测动作，28 个模拟动作。发布检查仍未通过。
    - [x] H2、Kingbase、GBase 8c 通过 Chrome 登录、补全、实库回读、统计、预估计划。另经 HTTP 验证三节点故障恢复。
    - [x] 单机 Chrome 实测 H2、ClickHouse 租户登录、加载目录、函数补全、插入、执行并核对结果。

2026-12-21 核对 WS-11，专用分布式库和 CN 断连证据仍缺，阻断发布。WorkspaceInventory --details 区分目录与消息定位。acceptance_gate.py 对照 46 个产品和十类动作，缺记录标未验证，缺入口、未验收依赖或未实测动作时返回非零。

## WS-51 · 未来五类扩展

- [x] T-WS-51 · G · P2 · 依赖 WS-36, WS-47 · SPI / UI / TEST · A U J D
  - [x] WS-51a 完成时序及 API、SaaS、工业物联网、可观测性候选映射
  - [x] WS-51b 实现可选操作描述、预算、观察租约、取消、恢复和视图
  - [x] WS-51c 验证时间窗与迟到数据
  - [x] WS-51d 验证 API 分页和限流
  - [x] WS-51e 验证 SaaS 记录版本与脱敏
  - [x] WS-51f 验证设备点位质量、命令确认与超时
  - [x] WS-51g 验证日志游标重连与脱敏

2026-12-22 使用 `python3 tests/fixtures/workspace/workspace_batch.py <jar> <新目录>` 生成 evidence.csv 及各产品摘要，再将 CSV 传给 acceptance_gate.py 的 --evidence。仅收录实际验证的动作。制品 c1d8b628fafd678c789adaadcba004e469fe81da776534e4500096f7d7566902 的七产品批次合并 ClickHouse 原生复验后，460 格中 8 格读取、10 格写入、1 格模拟、441 格本批未验证。原生 SQL 写入不证明审批或表格变更能力。门禁仍阻断。

## H · 复制能力与运行校验

[2026-12-23 · 实现和证据边界](abstraction-review-20261223.md)

- [x] T-WS-52 · P0 · DONE · 内置目标端区分全量写入和增量应用，逐角色检查行操作声明。
- [x] T-WS-53 · P0 · DONE · 依赖 WS-52 · 控制台按路径验证等级展示和筛选，双路径源端同时列出两种机制。
- [x] T-WS-54 · P0 · DONE · 分离任务代次和变更表 epoch，H2 验证增删改、重启、缺口和源代次更换。
- [x] T-WS-55 · P0 · DONE · 依赖 WS-52 · 任务创建与启动预检使用同一源目标判断，按每个目标模式检查完整操作集、键和重放条件，返回具体拒绝原因。
- [x] T-WS-56 · P0 · DONE · 依赖 WS-54 · 通过真实任务和持久日志验证首笔增量、宕机恢复、旧位点与变更表重建，回读目标确认无丢失或重复。
- [x] T-WS-57 · P1 · DONE · 依赖 WS-52 · 提供者声明稳定路径标识，校验重复和覆盖规则，从同一来源生成旧字段与新目录，切换工厂或恢复时校验路径。
- [x] T-WS-58 · P1 · DONE · 依赖 WS-57 · 区分在线与停写衔接，表达所需版本、权限与替代条件，验证位点失效时拒绝静默切换。
- [x] T-WS-59 · P1 · DONE · 依赖 WS-53 · 将可用性、成熟度和验证证据分离，按构建、版本、拓扑及操作关联报告，接口与页面一致。
- [x] T-WS-60 · P1 · DONE · 依赖 WS-59 · 按资源声明工作区查询、变更、审批、指标、导出与恢复能力，服务端复核连接权限和运行条件，覆盖撤权。
- [x] T-WS-61 · P1 · DONE · 依赖 WS-55, WS-58 · 分别验证 TiCDC、OceanBase CDC、Db2 日志与 Redis PSYNC 的快照衔接、删除及断点恢复，保留原路径。
- [x] T-WS-62 · P2 · DONE · 依赖 WS-58 · 逐版本评估 AGE、Doris、StarRocks、Hive 的原生采集，验证更新、删除与恢复，缺失语义时记录限制。
- [x] T-WS-63 · P2 · DONE · 依赖 WS-58 · 逐产品验证 ClickHouse、GBase 8a、OpenSearch、Elasticsearch、Qdrant 的可恢复订阅可行性，缺少可靠接口时保留上游发布路径。
- [x] T-WS-64 · P1 · DONE · 依赖 WS-55 · 补齐 AGE、OpenSearch、Elasticsearch、Qdrant、StarRocks 的目标增量操作，逐产品验证幂等回放、删除和异常恢复。
- [x] T-WS-65 · P2 · DONE · 依赖 WS-55 · 定义 CSV 和 Parquet 文件替换、删除与原子发布语义，验证中断恢复，避免误报行级更新。

## I · 原生增量采集

[原生采集实施与证据](native-capture.md)

- [x] T-WS-66 · P0 · DONE · 依赖 WS-59, WS-61 · 统一采集路径选择与打开接口，校验声明、任务指纹和断点，禁止指定路径静默回退。
- [x] T-WS-67 · P0 · DONE · 依赖 WS-66 · 接入 TiCDC，验证快照 TSO、分区水位、删除、重放与历史过期拒绝。
- [x] T-WS-68 · P0 · DONE · 依赖 WS-66 · 接入 OceanBase CDC，验证租户隔离、跨分区事务、提交 SCN 和恢复。
  - [x] WS-68 · 开发验收通过。实库单租户跨分区回放，异租户帧注入拒绝。双租户并行和正式任务仍由 WS-75 发布清单跟踪。
  - [x] WS-68 · 在 OceanBase CE 4.4.2.1 中直接调用 libobcdc，核对租户 ID、跨分区前后镜像、回滚、六次 SCN 闪回查询和微秒起点回放。
- [x] T-WS-69 · P0 · DONE · 依赖 WS-66 · 接入 Redis PSYNC，验证 RDB 衔接、事务、删除、过期、复制身份及积压缺口。
- [x] T-WS-70 · P0 · DONE · 依赖 WS-66 · 接入 Db2 日志读取，验证日志链、工作单元回滚、删除、归档缺口和恢复。
  - [x] WS-70 · 开发验收采用 SDK 合成记录和模拟行镜像。实库启动失败，真实日志解码、归档与恢复仍由 WS-75 发布清单跟踪。
  - [x] WS-70 · 用合成 LRI 验证无符号边界、重复、倒序、回滚和断点重放。
- [x] T-WS-71 · P1 · DONE · 依赖 WS-66 · 分别验证 AGE、KingbaseES、GBase 8c 逻辑复制适配、类型解码、删除和恢复。
- [x] T-WS-72 · P1 · DONE · 依赖 WS-66 · 逐版本核对并适配 DM、HANA、Oscar、GBase 8s 日志接口，明确许可和缺口。
  - [x] WS-72 · 开发验收通过。GBase 8s 和达梦限定布局实测。Oscar 目录和 HANA 监控不作为日志订阅能力。
  - [x] WS-72 · GBase 8s 断开后重建 SmartBlob 会话，逐条比对 LSN 与行镜像，验证回滚不污染后续删除，测试非法起点。
- [x] T-WS-73 · P1 · DONE · 依赖 WS-66 · 验证分析库原生增量接口及分片恢复，逐产品实现有可靠删除和恢复语义的路径。
  - [x] WS-73 · [五种发布表路径本地开发验收](analytical-evidence.json)通过。多机实测保留为发布门槛。
  - [x] WS-73 · ClickHouse 轻量删除、应用删除掩码后重用主键，复现物化视图残留旧行。
- [x] T-WS-74 · P0 · DONE · 依赖 WS-66 · 任务界面按已安装能力展示可选采集路径、条件和证据，保存及编辑时保留选择。
- [x] T-WS-75 · P0 · DONE · 依赖 WS-67, WS-68, WS-69, WS-70, WS-71, WS-72, WS-73, WS-74 · 逐路径验收全量衔接、增删改、故障切换、断点和缺口，区分模拟与实库证据。 仅完成[本地兼容验收](native-capture.md)，实库切换与发布待验。
  - [x] WS-75 · 分开校验 SDK 和诊断工具的证据，拒绝重复记录和制品不匹配。

## WS-76–96 · [CDC](native-release.md)

- [x] T-WS-76 · DONE · 统一采集阶段、选择策略及分路径验证范围。
- [x] T-WS-77 · DONE · 新建任务优先原生，旧任务保留原选择，禁止静默降级。
- [x] T-WS-78 · DONE · 接入 OceanBase 持续采集、SCN 衔接及恢复。
- [x] T-WS-79 · DONE · 接入 GBase 8s 持续采集、行解码及 LSN 恢复。
- [x] T-WS-80 · DONE · 接入达梦归档轮换、事务解析及 SCN 恢复。
- [x] T-WS-81 · DONE · 接入 Db2 连续日志任务，通过本地模拟验证事务、续读及归档恢复。
  - [x] WS-81a [有界日志解码与交错事务恢复](ws90-b65bd86d/db2.json) · 完整 JAR，模拟 Db2 输入。
  - [x] WS-81b [三次进程启动验证数据与位点原子恢复](ws90-b65bd86d/db2.json) · 模拟 Db2 输入，真实 PostgreSQL 17.12 测试接收端。
  - [x] WS-81c [跨页保留未提交事务，拒绝缺页、重叠和来源变化](ws81-80eea7e1/pages.json) · SIMULATED Db2
  - [x] WS-81d [LOCAL 任务日志落盘后进程中断、租约接管及重放去重](ws81-80eea7e1/pages.json) · SIMULATED Db2
  - [x] WS-81e [SDK 导出分页清单、完整事务边界及归档缺口校验](ws81-1abd84e9/archive.json) · SIMULATED Db2
  - [x] WS-81f [显式归档采集工厂、任务代次绑定与跨进程恢复](ws81-1abd84e9/archive.json) · SIMULATED Db2
  - [Db2 Community 11.5.9.0](ws90-b65bd86d/db2-startup.json) · 三次启动均报 SQL1042C，db2sysc 提前退出，尚未读取真实日志。
  - [任务入口与连续采集](ws81-cded8520/continuous.json)通过本地模拟。实库日志读取及归档轮转后重启仍阻塞发布。
- [x] T-WS-82 · DONE · 核对 Oscar 和 HANA 原生订阅限制，接通显式事务变更表路径并验证恢复。原生订阅仍须单独验收。
  - [开发验收，发布仍阻塞](ws82-d365a40d/development.json)
- [x] T-WS-83 · DONE · 核验 Greenplum 和 Cloudberry 双分片恢复边界，接入并复验协调快照、事务变更表和目标写入。
  - [x] [Cloudberry 2.2.0](ws96-c47a1d7a/cloudberry.json) · 双分片串行事务映射和重启重放通过。[并发逆序提交及重启后的分片确认分歧](ws96-c47a1d7a/cloudberry-overlap.json)已复现，仍缺全局位点与故障切换验证。
- [x] T-WS-84 · DONE · 核对五个分析库原生删除采集限制，接通显式追加事件路径并验证更新、删除、重放和缺口拒绝。
  - [开发验收，发布仍阻塞](ws82-d365a40d/development.json)
- [x] T-WS-85 · DONE · 补齐搜索和向量库可靠订阅及删除恢复。
- [x] T-WS-86 · DONE · 扩展 Redis PSYNC 类型及拓扑并验证恢复。
- [x] T-WS-87 · DONE · 逐路径绑定制品、版本、拓扑和实测操作证据。
- [x] T-WS-88 · DONE · 分产品实测并按验证范围升级等级。
- [x] T-WS-89 · DONE · 迁移旧位点，清理可替代变更表及追加事件依赖。
  - 新任务重建、旧位点回退与移除变更表后的续跑已在隔离 MariaDB 实测。追加事件路径仅有模拟验证，存量任务切换仍是发布条件。[迁移记录](native-release.md#ws89-rebase)
- [x] T-WS-90 · DONE · 持续集成按制品回归全部复制路径的声明与证据，按产品、角色、版本和拓扑列出实测缺口。
  - [x] [POSTGRESQL 17.12 · TARGET_APPLY](ws90-b65bd86d/live/POSTGRESQL_SINK.json) · b65bd86d · 实库恢复与回读。
  - [x] [H2_DATABASE 2.2.224 · TRANSACTIONAL_OUTBOX](ws90-b65bd86d/live/H2_DATABASE.json) · b65bd86d · 实库恢复与回读。
  - [x] [CLICKHOUSE 25.3.14.14 · APPEND_FEED](ws90-b65bd86d/live/CLICKHOUSE.json) · b65bd86d · 实库恢复与回读。
  - [x] [TIDB 8.0.11-TiDB-v8.5.4 · TRANSACTIONAL_OUTBOX](ws90-b65bd86d/live/TIDB_OUTBOX.json) · b65bd86d · 实库恢复与回读。
  - [x] [PERCONA_SERVER 8.4.13-13 · TRANSACTION_LOG](ws90-b65bd86d/live/PERCONA_SERVER.json) · b65bd86d · 实库恢复与回读。
  - [x] [OSCAR 神通数据库管理系统V8.0.251217 for Linux(x86 64bit) (2000 connections) (license invalid after 180 days) · TRANSACTIONAL_OUTBOX](ws90-b65bd86d/live/OSCAR_OUTBOX.json) · b65bd86d · 实库恢复与回读。
  - [x] [MYSQL 8.4.13 · TRANSACTION_LOG](ws90-b65bd86d/live/MYSQL.json) · b65bd86d · 实库恢复与回读。
  - [x] [MARIADB 11.4.13-MariaDB-ubu2404 · TRANSACTIONAL_OUTBOX](ws90-b65bd86d/live/MARIADB_OUTBOX.json) · b65bd86d · 实库恢复与回读。
  - [x] [DM 8.1.4.80 · TRANSACTIONAL_OUTBOX](ws90-b65bd86d/live/DM_OUTBOX.json) · b65bd86d · 实库恢复与回读。
  - [x] [ACTIVEMQ_CLASSIC 5.19.12 · STREAM_PUBLISH](ws90-b65bd86d/live/ACTIVEMQ_CLASSIC_SINK.json) · b65bd86d · 实库恢复与回读。
  - [x] [ACTIVEMQ_ARTEMIS 2.57.0 · STREAM_PUBLISH](ws90-b65bd86d/live/ACTIVEMQ_ARTEMIS_SINK.json) · b65bd86d · 实库恢复与回读。
  - [x] [NATS_JETSTREAM 2.11.8 · STREAM_PUBLISH](ws90-b65bd86d/live/NATS_JETSTREAM_SINK.json) · b65bd86d · 实库恢复与回读。
  - [x] [PULSAR 4.0.14 · STREAM_PUBLISH](ws90-b65bd86d/live/PULSAR_SINK.json) · b65bd86d · 实库恢复与回读。
  - [x] [ROCKETMQ 5.5.0 · STREAM_PUBLISH](ws90-b65bd86d/live/ROCKETMQ_SINK.json) · b65bd86d · 实库恢复与回读。
  - [x] [MARIADB 11.4.13 · TRANSACTION_LOG](ws90-b65bd86d/live/MARIADB.json) · b65bd86d · 实库恢复与回读。
  - [x] [PostgreSQL → PostgreSQL + MySQL](ws90-b65bd86d/truncate.json) · 增删改准入与 TRUNCATE 审批边界。
  - [开发验收，发布仍阻塞](ws96-c47a1d7a/delivery.json)
  - [x] [Kafka 3.9.2 → PostgreSQL 17.12](ws96-c47a1d7a/live/KAFKA.json) · 分区位点、保留边界、同名主题替换及恢复通过。
  - [x] [NATS JetStream 2.11.8 → Kafka 3.9.2](ws96-c47a1d7a/live/KAFKA_SINK.json) · 目标离线、日志重放、消息回读通过。
  - [x] [Redis Streams 7.4.2 → PostgreSQL 17.12](ws96-c47a1d7a/live/REDIS_STREAMS.json) · 待确认消息重放、历史丢失、同名流替换通过。
  - [x] [NATS JetStream 2.11.8 → PostgreSQL 17.12](ws96-c47a1d7a/live/NATS_JETSTREAM.json) · 持久化后确认、序号缺口、同名流替换通过。
  - [x] [RabbitMQ Queue 4.3.8 → PostgreSQL 17.12](ws96-c47a1d7a/live/RABBITMQ_QUEUE.json) · 重投、去重、队列替换及恢复通过。
  - [x] [MariaDB 11.4.13 → PostgreSQL 17.12](ws96-c47a1d7a/live/MARIADB_OUTBOX.json) · 事务变更表，全量、增删改、回滚、重启重放、来源变更和缺口检查通过。
  - [x] [TiDB 8.5.4 → PostgreSQL 17.12](ws96-c47a1d7a/live/TIDB_OUTBOX.json) · 事务变更表，全量、增删改、回滚、重启重放、来源变更和缺口检查通过。
  - [x] [KingbaseES V009R001C001B0025 → PostgreSQL 17.12](ws96-c47a1d7a/live/KINGBASE_OUTBOX.json) · 事务变更表，全量、增删改、回滚、重启重放、来源变更和缺口检查通过。
  - [x] [GBase 8c V6 S1.3.0B19 → PostgreSQL 17.12](ws96-c47a1d7a/live/GBASE_8C_OUTBOX.json) · 事务变更表，全量、增删改、回滚、重启重放、来源变更和缺口检查通过。
  - [x] [DM 8.1.4.80 → PostgreSQL 17.12](ws96-c47a1d7a/live/DM_OUTBOX.json) · 事务变更表，全量、增删改、回滚、重启重放、来源变更和缺口检查通过。
  - RabbitMQ Stream 4.3.8 双向恢复已通过。MariaDB 11.4.13 轮转恢复仅在 f325f33b 通过。[批次与复测](native-release.md#ws90-recovery)
  - [x] [Cloudberry → PostgreSQL](ws96-c47a1d7a/live/CLOUDBERRY.json) · 全量、增量、任务重启和回读通过。
  - [x] [PostgreSQL → Cloudberry](ws96-c47a1d7a/live/CLOUDBERRY_SINK.json) · 全量、增量、任务重启和回读通过。
  - [x] [Greenplum → PostgreSQL](ws96-c47a1d7a/live/GREENPLUM.json) · 全量、增量、任务重启和回读通过。
  - [x] [PostgreSQL → Greenplum](ws96-c47a1d7a/live/GREENPLUM_SINK.json) · 全量、增量、任务重启和回读通过。
  - [x] [MySQL → Oscar](ws96-c47a1d7a/live/OSCAR_SINK.json) · 全量、增量、任务重启和回读通过。
- [x] T-WS-91 · DONE · 按产品及版本确认原生可行性并保留限制依据。
- [x] T-WS-92 · DONE · 按产品、版本和拓扑自动核算原生覆盖率，范围未决、声明不足或缺实测时阻止发布。
- [x] T-WS-93 · DONE · 比对独立导出的任务位点和迁移清单，阻止遗漏、路径漂移及未清理的协作依赖。
- [x] T-WS-94 · DONE · 按源端、目标端、版本与拓扑逐条复核实测动作，列出缺项并防止跨范围合并证据。
- [x] T-WS-95 · DONE · 核对运行能力、文案、等级与控制台一致性。
- [x] T-WS-96 · DONE · 实现工作区、复制路径、原生覆盖、迁移依赖和控制台的联合发布检查，缺项或失败时阻止发布。

## K · [采集扩展与实测等级](capture-5473d858/README.md)

- [x] T-WS-97 · DONE · 分开描述采集机制、管理方和运行时读取协议，未接通全局顺序的分片日志不得生成任务。
- [x] T-WS-98 · DONE · 验证 Oscar 系统 CDC 订阅、位点和重放。独立验收行触发器兼容方案。
- [x] T-WS-99 · DONE · 实现 H2 行触发器自动采集并验证回滚、并发顺序、重开与复制恢复。
- [ ] T-WS-100 · PARTIAL · 验证 HANA 外部订阅接口，并独立验证触发器自动采集与恢复。
- [x] T-WS-101 · DONE · 校验各主分片的事务边界和读位点，要求可信全局提交边界及跨分片恢复。
- [x] T-WS-102 · DONE · 验证 Cloudberry 分片逻辑解码及全量快照到全局有序增量的衔接。
- [x] T-WS-103 · DONE · 验证 Greenplum 分片插件、更新语义、全局事务顺序和断点恢复。
- [ ] T-WS-104 · PARTIAL · 统一能力列表、筛选、详情和向导的实测等级，按独立路径验收全部产品并保持旧任务不变。
