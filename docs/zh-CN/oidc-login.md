# 使用组织账号登录

[English](../en/oidc-login.md)

Rivomesh 支持通过一个 OpenID Connect（OIDC）身份提供方登录共用 HTTPS 入口的 Controller。组织身份须明确绑定到已有的 Rivomesh 账号。角色、任务权限和节点权限均由共享账号目录决定。身份提供方传入的邮箱、用户名、角色和用户组都不会授予 Rivomesh 权限。浏览器令牌登录和 Bearer API 仍可使用。

## 配置身份提供方和 Controller

在身份提供方注册机密客户端，启用授权码流程、PKCE S256、`client_secret_basic` 以及 `RS256` 签名。登记确切的回调地址，例如 `https://sync.example.gov/auth/oidc/callback`。绑定使用提供方向该客户端签发的、区分大小写的稳定 `sub`。同一个用户在不同 OIDC 客户端的 pairwise subject 可能不同。授权端点和令牌端点必须是与 issuer 同源的固定 HTTPS 地址。通过可信的管理通道取得提供方当前使用的 `kid` 和 RSA 公钥。[OpenID Connect Core](https://openid.net/specs/openid-connect-core-1_0.html)、[OAuth 2.0 安全最佳实践](https://www.rfc-editor.org/rfc/rfc9700.html)

以可运行的[全局共享控制配置](global-control.md)为基础。在新建绑定前，先把所有成员升级到支持外部身份绑定的版本。为承接登录路径的 Controller 配置相同的 OIDC 参数和外部站点地址。控制库账号须允许初始化共享表 `rmc_oidc_attempt`。Agent 无需配置 OIDC 或组织身份密钥。

```yaml
sessions:
  enabled: true
  secureCookie: true
  publicOrigin: https://sync.example.gov
oidc:
  issuer: https://identity.example.gov/tenant
  authorizationEndpoint: https://identity.example.gov/tenant/authorize
  tokenEndpoint: https://identity.example.gov/tenant/token
  clientId: rivomesh-console
  clientSecret: "${RIVOMESH_OIDC_CLIENT_SECRET}"
  keyId: provider-rsa-2026
  rsaPublicKey: BASE64_DER_SUBJECT_PUBLIC_KEY_INFO
```

`rsaPublicKey` 使用 2048–4096 位 RSA 公钥的 DER SubjectPublicKeyInfo 标准 Base64，去掉 PEM 首尾行和空白。Linux 和 Docker 通过 Controller 进程环境配置客户端密钥。手动 Kubernetes 将平台配置放入 ConfigMap，再通过 Pod 的 `secretKeyRef` 注入 `RIVOMESH_OIDC_CLIENT_SECRET`。使用 Helm 时，在全局控制配置基础上设置 `sessions.publicOrigin` 和 `oidc.enabled=true`，其他 OIDC 参数沿用以上名称。通过 `oidc.existingSecret` 和 `oidc.clientSecretKey` 引用 Kubernetes Secret。

在同一 HTTPS 入口转发 `/`、`/auth/oidc/*` 和 `/api/*`。避免入口访问日志保存回调的请求参数。确保 Controller 能通过 JVM 信任的证书链访问提供方，且各节点时钟同步。启用后登录页出现 **使用组织账号登录**。也可书签访问同一域名下的 `/auth/oidc/start`。

Apache APISIX 3.19.0 独立网关已通过真实 Keycloak 和 Chrome 验收，涵盖 PostgreSQL、MySQL 两种共享控制库。测试把授权起点与回调分派给不同 Controller。在实际 HTTPS 入口配置中使用统一的公开来源，代理日志仅记录必要的路径、后端和状态，排除请求参数、Cookie、认证头和请求体。[APISIX 独立部署](https://apisix.apache.org/zh/docs/apisix/deployment-modes/) · [实库复现](../../tests/keycloak-oidc/README.md)

## 绑定和撤销

使用管理员账号进入控制台的 **账号与授权**。在已有账号上选择 **绑定组织身份**，填写组织身份提供方为此客户端签发的、区分大小写的 subject。表单显示当前 issuer，预览仅显示是否填写了 subject。绑定后，账号卡片显示 issuer 和主体摘要。需要变更时选择 **替换组织身份**，也可使用 **撤销组织身份** 移除绑定。提交成功后请重新登录。

当前 Controller 停用组织账号登录后，仍可查看和撤销已有绑定。目录修订冲突时，先刷新账号并重新核对。提交结果不明时，如果会话仍有效，可原样重试以沿用同一请求 ID。如果会话已经失效，请重新登录后查看账号卡片。

### API

1. 使用现有 Rivomesh 管理员账号登录，创建或核对本地账号的角色、任务权限和节点权限。
2. 通过 `GET /api/accounts` 取得当前目录修订值。
3. 调用 `PUT /api/accounts/{accountId}/external-identity`，提供新的 `X-Request-ID`、目录修订、确切 issuer 和 subject。使用管理员浏览器会话时，须提供对应的 `Origin` 和 `X-CSRF-Token`。管理员也可用 Bearer API 认证操作。
4. 撤销时向同一路径发出 `DELETE`，提供新的 `X-Request-ID`，请求体只包含 `expectedRevision`。本地账号和令牌仍可登录，也可独立停用或轮换。

绑定请求体示例

```json
{
  "expectedRevision": "current-directory-revision",
  "issuer": "https://identity.example.gov/tenant",
  "subject": "subject-issued-to-this-client"
}
```

管理员在账号列表 API 可查看 issuer 和 subject 的 SHA-256 摘要。一个提供方身份只能绑定一个账号。绑定、替换和撤销按共享目录修订规则使所有 Controller 的旧浏览器会话失效。管理员操作记录为 `ACCOUNT_EXTERNAL_BIND` 和 `ACCOUNT_EXTERNAL_REVOKE`。登录回调成功后，审计可追踪本地账号，授权码、令牌和 subject 不写入审计。

## 启用身份提供方主动退出

在每个 Controller 的平台配置或 Helm values 中设置 `oidc.backChannelLogout: true`。在身份提供方注册该客户端的后端退出 URL，例如 `https://sync.example.gov/auth/oidc/backchannel-logout`，并开启会话 ID 要求。同一个提供方会话的 ID token 和签名退出令牌必须携带同一 `sid`。让提供方信任入口的 TLS 证书，并排除该端点的请求正文日志。[OpenID Connect 后端退出规范](https://openid.net/specs/openid-connect-backchannel-1_0.html) · [Keycloak TLS 信任配置](https://www.keycloak.org/server/keycloak-truststore)

启用后重新登录，使浏览器会话关联提供方会话。Rivomesh 按签发方和客户端保存会话 ID 的哈希。收到有效通知后，共享存储撤销相匹配的浏览器会话，并拒绝同一会话的延迟回调。端点接收表单 POST，撤销后返回 HTTP 200，审计记录 `POST_OIDC_BACKCHANNEL_LOGOUT`，原始令牌和会话 ID 均不进入审计。其他提供方会话和 Bearer 凭据仍按原有权限访问。

## 使用原版 MaxKey

在 **系统设置 → 组织登录** 选择对应协议。使用 MaxKey 标准授权和令牌地址时，RivoMesh 在验证 ID Token 后识别原版 MaxKey 响应，并自动使用同源的 UserInfo 和在线票据验证地址。自定义 MaxKey 路由可以填写这两个地址。将 UserInfo 响应格式设为普通 JSON，并使其中的 `sub` 与 ID Token 的 `sub` 一致。MaxKey 结束会话后，RivoMesh 在下次访问时撤销会话。身份源暂时无法核对票据时，只影响使用这类票据的浏览器会话。

原生 TokenBased 使用专用 POST 应用和 16 位 AES 密钥，向回调发送包含 `userId` 的令牌。注册一个同源 OIDC 客户端，用于确认用户和票据，开启授权码、PKCE S256、`openid profile` 及普通 JSON UserInfo。在 TokenBased 表单填写此客户端的确认授权端点、令牌端点和凭据。两个应用使用界面显示的同一回调，账号绑定使用 MaxKey `userId`。现有 RS256 签名 TokenBased 档案可留空确认授权端点。原版端点见 [MaxKey 配置](../sdd/013-data-workspace-governance/spec.md#maxkey-的-oidc-配置)。

## 组织账号首次登录登记

组织账号的显示名称优先使用已验证的个人资料，例如 `name`、`displayName` 或 `display_name`。标准 OIDC 会请求 `profile`，也可在「系统设置 → 组织登录」填写同源的「用户信息端点」。只有 UserInfo 的 `sub` 与 ID Token 一致时才读取名称。已有账号若仍显示 subject，在下次登录取到有效名称时会补全。管理员手动设置的名称会保留。

在「系统设置 → 组织登录」为单机托管或 Ratis 档案启用「首次登录时创建账号」。Ratis 集群在全部控制器升级后启用。留空时继续使用显式账号绑定。新身份通过验证后，RivoMesh 登记一个零权限账号并打开欢迎页，管理员可在「账号与授权」找到该账号并分配权限。已有绑定优先使用。FormBased 继续校验已有本地账号。

停用、解绑或删除后，原组织身份无法自行重新登记。管理员可以按需启用账号并恢复绑定。账号目录显示首次登记时间，安全审计时间线记录成功的组织登录。

需要恢复被禁止重新登记的组织身份时，管理员可在「账号与授权」找到已删除的组织账号卡片，再点击「恢复组织登录」。核对卡片和弹窗中的原账号记录后确认。用户下次成功登录会创建一个零权限成员。原账号及其审计记录会保留。浏览器回调失败时会显示排查编号，可用该编号关联服务端日志。

## 常见问题

- **OIDC_LOGIN_DENIED**。从 Rivomesh 登录页重新开始。发起登录的浏览器须在五分钟内使用一次回调。新尝试仍失败时，核对确切 issuer、用户 subject、ID Token 的受众、签名公钥和本地账号状态。
- **OIDC_PROVIDER_UNAVAILABLE**。检查每个 Controller 到固定令牌端点的连通性和 JVM 证书信任，恢复后重新发起登录。已消费的回调不能重试。控制库不可用时返回 `CONTROL_STORE_UNAVAILABLE`。
- **ACCOUNT_EXTERNAL_IDENTITY_CONFLICT**。在共享目录核对已有绑定，明确撤销后再绑定给另一个账号。
- **组织账号停用或已退出**。启用后端退出后，提供方发来的有效签名通知会立即结束关联会话。提供方无法发送通知时，请撤销外部绑定或停用本地账号。会话以 ID Token 到期时间和 Rivomesh 会话期限中较早者为准。Rivomesh 退出结束本地会话。
- **OIDC_LOGOUT_DENIED**。检查表单 POST 中的 RS256 退出令牌是否由当前密钥签名、签发方和受众是否匹配，并确认有退出事件及 `sid`、`jti`、`iat`、`exp`。会话已撤销时，延迟的登录回调返回 `OIDC_PROVIDER_SESSION_REVOKED`，用户须重新向提供方发起登录。
- **提供方轮换签名密钥**。协调所有 Controller 更新固定的 `kid` 和公钥后重启。配置切换期间已发起的登录从头开始。此档案采用固定端点与公钥，配置不自动发现或轮换。过渡时仍可使用本地令牌登录。

原 H2 模拟档案覆盖异常签名、一次性 state 和跨入口撤权。真实 Keycloak 26.7.4 也已在两个共享 PostgreSQL 的 Controller 和同一 HTTPS 入口通过。Chrome 从 A 发起登录，再经 B 完成 PKCE S256 回调。签名中的提供方管理员角色不改变本地 Viewer 和任务/节点权限。在 B 撤销绑定后，两个入口都拒绝原会话。[实库验收](../verification/README.md#native-keycloak-login-across-two-controllers) · [复验脚本](../../tests/keycloak-oidc/README.md)
