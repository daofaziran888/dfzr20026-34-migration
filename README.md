# 电梯安全监察调度服务

接收电梯档案、维保计划与故障处置请求，分配可过期的安全监察租约并核对回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## v2.0 → v2.1 领取轮次

v2.0 报文（`/api/dispatch/jobs`、`/claim`、`/jobs/{id}/ack`）保持原编号和原受理方式。v2.1 显式编号每个领取轮次：

```sh
# v2.1 领取指定任务（下一轮次），返回 round_id/round_no/token
curl -X POST http://127.0.0.1:8000/api/dispatch/v2.1/jobs/1/claim -H 'Content-Type: application/json' -d '{"worker":"node-02"}'
# 带签名的办结回执 / 补件
curl -X POST http://127.0.0.1:8000/api/dispatch/v2.1/jobs/1/ack -H 'Content-Type: application/json' \
  -d '{"round_id":2,"token":"…","result":"完成","summary":"…","signature":"SIG-2"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/v2.1/jobs/1/supplement -H 'Content-Type: application/json' \
  -d '{"round_id":2,"token":"…","content":"复检报告","signature":"SUP-2"}'
# 站长凭原 task_id 重开：返回实际生效的办结与补件
curl -X POST http://127.0.0.1:8000/api/dispatch/v2.1/tasks/TASK-20251201-001/reopen \
  -H 'Content-Type: application/json' -d '{"operator":"站长","note":"重核"}'
# 只读回查（两个版本都可用）
curl http://127.0.0.1:8000/api/dispatch/jobs/1/case
```

- 每轮次由领取它的协议与站点持有；切换期间另一版本只能回查，不能提交本轮。
- 办结与补件按 `(轮次, 类型, 内容/签名)` 归属：同一轮内同内容只记一次事实，下一轮次的相同签名/内容是新轮次的合法材料；旧轮材料不会进入新轮。
- v2.0 在切换前已落库但未回包的办结，重发原 `token` 会得到原办结（`replayed: true`，不重复结案）。
- 服务重启或部署回退后，未确认的提交凭原轮次令牌或原任务号接回；已确认的办结不会回到待领取列表，只有站长显式重开才重新可领取。

