# Loom 端口规范

> 默认控制端口：`7312`。端口号不得包含数字 `4`。

Loom 的 HTTP/gRPC 接入层只承载控制面请求、状态查询和事件投影。它不承载
Token、Decode、KV、GPU 或 RDMA 数据面流量。生产环境必须启用 mTLS、主体
认证、租户授权和请求幂等校验。

| 服务 | 默认端口 | 传输 | 用途 |
|---|---:|---|---|
| Loom Control API | 7312 | HTTP/HTTPS | Run、Cell、Factory、Replay 和 Drain 控制 |

端口由 `LOOM_PORT` 覆盖。服务绑定地址由 `LOOM_BIND` 覆盖，默认应为
`127.0.0.1` 或受控管理网地址。

本机参考服务提供 `GET /v1/healthz` 和 `POST /v1/schedule/validate`。
