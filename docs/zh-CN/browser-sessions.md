# 浏览器登录保持与会话恢复

English：[Browser sessions](../en/browser-sessions.md)。相关规格见 [SE-01～05](../sdd/001-control-recovery-compatibility/spec.md)、[Ratis 会话](../sdd/003-ratis-control/acceptance.md)及 [CW-03](../sdd/005-connection-workspace/acceptance.md)。

## 登录和恢复

仍使用部署令牌或托管账号令牌登录。页面用一次 `POST /api/session` 将 Bearer 令牌换成服务器会话，立即清空输入框；后续通过 HttpOnly Cookie 认证。页面脚本不保存长期令牌，不把会话写入 URL、localStorage 或 sessionStorage。刷新、新标签页和重新打开同一站点时，先 `GET /api/session` 恢复身份、任务范围和 CSRF 凭证，再加载任务；失效时回到登录页。语言偏好仍可写 localStorage。

单机默认将会话保存在内存中。启用 **记住浏览器** 后，会话保存到控制器原数据目录的 `browser-sessions`，在有效期内可跨单机进程重启恢复。会话文件使用 Cookie 哈希作为文件名。启动文件变更会话安全参数或时限时，原单机持久会话失效。Ratis 使用同一集群的会话存储，同域入口可复用 Cookie。

退出立即清空界面、配置草稿、原始差异及权限，并向服务端撤销当前会话。其他标签页通过 BroadcastChannel 收到退出通知；不支持该接口的浏览器在下次 API 请求/轮询发现失效。登录和退出请求在同一页面串行，避免晚到的登录响应留下有效 Cookie。旧 API 响应不能恢复已清除的界面。刷新发现 Cookie 已换为另一会话时，先清空旧身份草稿及详情，再恢复新身份权限。服务端未确认退出时显示失败提示，可再次点击退出重试；只清空界面不能当成已经撤销服务器凭证。

## 配置

管理员可打开 **账号与授权 → 登录会话设置**，设置关闭浏览器后保留登录、空闲期限和最长有效期。设置保存后对新登录生效，已登录会话按签发时的时限到期。单机保存到原状态目录，Ratis 集群由多数派提交同一份策略。启用托管账号后，管理员可撤销全部浏览器会话。现有密码及 API 令牌仍可用于重新登录。

`PlatformConfig.sessions` 和 Helm 顶层 `sessions` 支持相同字段：

| 字段 | 默认 | 语义 |
|---|---|---|
| enabled | true | 是否允许换取浏览器会话；关闭后 Bearer API 仍可用 |
| secureCookie | true | 生产 Cookie 为 `__Host-rivomesh-session`，要求 HTTPS；HttpOnly、SameSite=Strict、Path=/，无 Domain |
| publicOrigin | 不设置 | 代理后的精确外部地址，例如 `https://sync.example.com`，不含末尾斜线、路径、查询或用户信息 |
| idleSeconds | 1800 | 最后一次通过校验的操作或界面交互后的空闲期限，30～86400 秒 |
| absoluteSeconds | 28800 | 从登录起的硬期限；不少于空闲期限，最多 604800 秒；轮询不能延长 |
| rememberBrowser | false | 默认使用会话 Cookie。true 时设置受绝对期限约束的 Max-Age，并支持单机原卷重启后的恢复 |
| maximum | 1000 | 单控制器最大在用会话数，1～10000；创建时清理过期记录，满额拒绝新登录 |

定时状态读取不增加空闲时间。通过 Origin 和 CSRF 校验的操作以及控制台主动键盘、指针交互会更新活动时间，页面交互每十秒最多提交一次。浏览器的“恢复上次会话”可能保留会话 Cookie，关闭页面后如需撤销会话应使用退出按钮。

生产反向代理示例：

```yaml
sessions:
  secureCookie: true
  publicOrigin: https://sync.example.com
  idleSeconds: 1800
  absoluteSeconds: 28800
  rememberBrowser: false
  maximum: 1000
```

TLS 在代理终止，控制服务本身仍是 HTTP。代理应只允许授权网络到达后端，向浏览器提供 HTTPS；`publicOrigin` 明确外部地址，程序不信任客户端提供的 X-Forwarded-*。不配置时按 `https://Host` 验证浏览器来源。Cookie 写请求必须有精确匹配的 Origin 和正确 `X-CSRF-Token`，缺失或错误均拒绝。

开发预览 `http://127.0.0.1:18088` 及本地示例显式使用 `secureCookie: false`，Cookie 名为 `rivomesh-dev-session`。仅用于 HTTP 开发/本地访问。生产请改为上面的 HTTPS 配置。Helm 默认 Secure；本地 port-forward 预览可显式 `--set sessions.secureCookie=false`，生产指定 `--set sessions.publicOrigin=https://sync.example.com`。原生 YAML 的 ConfigMap 中修改相同字段。

## API 合同和身份撤销

| 请求 | 认证/结果 |
|---|---|
| POST /api/session | 只接受有效 Bearer；返回当前身份、CSRF 凭证及绝对到期时间，通过 Set-Cookie 签发会话；浏览器带 Origin 时须匹配部署配置 |
| GET /api/session | Cookie 返回身份、范围、csrfToken、expiresAt；Bearer 保持原身份视图，不签发 Cookie |
| POST /api/session/activity | Cookie + 同源 Origin + X-CSRF-Token，延长空闲期限，绝对期限保持不变 |
| POST /api/session/logout | Cookie + Origin + X-CSRF-Token；撤销服务端会话并清除 Cookie；任何角色均可退出 |
| 其他 API | Cookie 写请求必须通过 Origin/CSRF，随后继续检查原有角色、任务范围、修订、请求 ID 和审计 |

显式 Authorization 永远按 Bearer 校验，错误时不回退 Cookie；如果有效 Cookie 与有效 Bearer 属于不同账号，返回 409 `AUTHENTICATION_CONFLICT`。同账号显式 Bearer 继续使用 API 规则，不要求 Cookie CSRF。API/CLI 不会因为服务器新增会话而必须改为 Cookie。会话/CSRF 均不写入审计；日志保留账号和操作结果。

当前采用严格的目录修订撤销策略：**任何托管账号创建、修改、启用/停用、删除、令牌轮换或托管激活，都会使该控制器此前签发的全部浏览器会话在下次请求时失效**。这也包括执行修改的管理员，界面会要求重新登录；轮换当前账号令牌成功且收到响应时，页面可使用刚才已确认保存的新令牌自动换取一个全新会话。长期 Bearer 仍按最新目录逐次校验。配置模式更改身份需要重启，新身份修订会使旧会话失效。已经执行的同步操作不会因退出而撤销，仍按任务操作记录查询结果。

## FAQ 和故障处理

- **刷新又出现登录页？** 检查空闲或绝对期限、账号目录变化、本站 Cookie 和原持久目录。Ratis 负载均衡入口使用同一外部地址，并确认池中的节点属于同一授权集群。
- **HTTP 页面登录后无法恢复？** 默认 Secure Cookie 不经 HTTP 发送；本地开发显式设 `secureCookie: false`，生产配置 HTTPS。检查是否用了不同主机名或协议，Cookie 不在不同站点之间共享。
- **同一主机多个端口互相掉线？** 浏览器 Cookie 不按端口隔离；多个独立 Rivomesh 部署应使用不同主机名，避免同名 Cookie 相互覆盖。当前程序使用根路径，不支持同一站点下按子路径部署多个控制器。
- **403 ORIGIN_REJECTED？** 检查浏览器地址与 publicOrigin、TLS 和代理入口；不要通过移除 Origin/CSRF 检查解决。
- **403 CSRF_REJECTED？** 刷新恢复当前会话的 CSRF 凭证，旧页面和已轮换会话的凭证不能重用。
- **修改账号后全部退出？** 这是当前严格修订策略，重新登录即可；被停用/轮换的旧令牌不能继续使用。
- **409 SESSION_CAPACITY_REACHED？** 关闭页面不等于服务端退出；先退出不再使用的会话，等待过期，或按内存预算提高 maximum。已经过期的记录会在新建会话时回收。
- **退出提示未确认？** 恢复网络/审计服务后再次退出。需要立即封禁时，由其他管理员停用账号或轮换令牌；这会触发上述目录修订撤销。不要把 API 失败当成成功。

真实 HTTP 测试覆盖单机重启、Cookie 与权限恢复、空闲到期、退出撤销、代理地址和 Bearer 冲突。Ratis 集群回归覆盖跨入口的账户撤销和会话读取。参见 [CW-03 验收记录](../sdd/005-connection-workspace/acceptance.md)。
