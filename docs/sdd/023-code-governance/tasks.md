# RM-SDD-023 · 代码治理

## 第一批

- [x] T-CG-01 检查版本和扩展入口 · DONE
- [x] T-CG-02 统一 JDBC 快照开启 · DONE
- [x] T-CG-03 统一服务端表格凭据校验 · DONE
- [x] T-CG-04 统一浏览器编辑入口 · DONE
- [x] T-CG-05 核查消息源共用边界 · DONE
- [x] T-CG-06 验证候选制品 · DONE

## 第二批

- [x] T-CG-07 合并表格写入事务 · DONE
- [x] T-CG-08 合并单行执行和证据记录 · DONE
- [x] T-CG-09 收拢查询结果的编辑操作判断 · DONE
- [x] T-CG-10 验证第二批制品 · DONE

## 第三批

- [x] T-CG-11 统一逐表快照生命周期 · DONE
- [x] T-CG-12 统一快照位点复核 · DONE
- [x] T-CG-13 清理 MPP 目录重复实现 · DONE
- [x] T-CG-14 复用变更表读取事务 · DONE
- [x] T-CG-15 验证第三批候选包 · DONE

## 第四批 · 全仓治理收尾

v0.4 冻结剩余范围。共四批 39 项，前三批 15 项已有验收记录。第四批一次执行，不追加第五批。
[范围与标准](spec.md) · [实施与回退](plan.md) · [任务清单](tasks.md) · [验收表](acceptance.md)

每行依次列出任务、优先级、前置编号和状态。编号范围含首尾。

- [x] T-CG-16 冻结审查基线与动态入口 · P0 · CG-15 · DONE
- [x] T-CG-17 确认多版本读写与迁移范围 · P0 · CG-16 · DONE
- [x] T-CG-18 删除无效声明与不可达逻辑 · P1 · CG-16, CG-17 · DONE
- [x] T-CG-19 收拢任务生命周期与路由 · P0 · CG-16 · DONE
- [x] T-CG-20 统一租户授权与审计判定 · P0 · CG-16 · DONE
- [x] T-CG-21 统一复制进度与恢复判断 · P0 · CG-16 · DONE
- [x] T-CG-22 精简关系及分析型适配器 · P0 · CG-21 · DONE
- [x] T-CG-23 清理消息收发与恢复重复路径 · P0 · CG-21 · DONE
- [x] T-CG-24 梳理非 SQL 与文件适配器 · P0 · CG-21 · DONE
- [x] T-CG-25 合并类型与保真规则 · P0 · CG-22, CG-23, CG-24 · DONE
- [x] T-CG-26 合并工作区服务端公共流程 · P0 · CG-20 · DONE
- [x] T-CG-27 清理页面、路由和请求入口 · P1 · CG-16 · DONE
- [x] T-CG-28 合并前端状态与公共组件 · P1 · CG-26, CG-27 · DONE
- [x] T-CG-29 清理样式、图标与翻译资源 · P1 · CG-27 · DONE
- [x] T-CG-30 统一连接器能力与描述来源 · P1 · CG-22, CG-23, CG-24, CG-26 · DONE
- [x] T-CG-31 清理配置、别名与默认值 · P1 · CG-16, CG-17 · DONE
- [x] T-CG-32 合并 SQL 脚本与内嵌结构定义 · P0 · CG-16, CG-17 · DONE
- [x] T-CG-33 清理依赖与构建装配 · P1 · CG-16 · DONE
- [x] T-CG-34 统一部署与运维配置 · P1 · CG-31, CG-33 · DONE
- [x] T-CG-35 合并冗余测试与无效 Mock · P1 · CG-16 · DONE
- [x] T-CG-36 演练并按条件迁移旧数据 · P0 · CG-17, CG-20, CG-21, CG-32 · DONE
- [x] T-CG-37 退役重复版本与旧分派 · P0 · CG-31, CG-33, CG-36 · DONE
- [x] T-CG-38 同步双语文档和运维说明 · P2 · CG-16 · DONE
- [x] T-CG-39 验收第四批并核对残留 · P0 · CG-16–CG-38 · DONE
