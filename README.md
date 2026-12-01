# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒（可用 `DISPATCH_LEASE_SECONDS` 覆盖）。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 租约到期与责任交接

租约到期后，队列不再把旧节点当作当前执行人：

```sh
curl http://127.0.0.1:8000/api/dispatch/jobs                     # 过期的投递回到「待领取」，worker 为 null
curl http://127.0.0.1:8000/api/dispatch/jobs/1                   # 当前执行人、上一任执行人、租约历史、凭证状态
curl http://127.0.0.1:8000/api/dispatch/jobs/1/credential        # 读取「过期责任凭证」
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs/1/renew -H 'Content-Type: application/json' -d '{"worker":"node-02"}'
curl -X POST http://127.0.0.1:8000/api/handover -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","to_worker":"node-03","from_worker":"node-01"}'
```

- 续领与交班是同一个投递上的原子竞争：先提交的一方取得新的有效租约，另一方返回 409；两者不会同时获得可办理资格。
- 只有当前租约的 `token` 能完成回执。过期租约的旧 `token` 迟到时返回 409，不能结束新节点的租约；投递办结后重复回执同样返回 409。
- 过期责任凭证只能用于交班，不能用于完成回执。它一次性使用：某条租约被续领或交班替代后，其凭证立即失效，只可回查。
- 队列历史（`/api/dispatch/jobs/{id}/leases`）、租约记录（`GET /api/claim`）与交班详情（`GET /api/handovers/{id}`）都会保留每一任执行节点、结束原因与当前唯一可确认的执行人，便于值班人核对上一任应补的说明。
