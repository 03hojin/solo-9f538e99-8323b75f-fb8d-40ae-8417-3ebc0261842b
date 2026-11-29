# SIP 寻线演练台

一个值班台号码打一次电话，让 2～6 台本地样例分机都获得接听机会。用 FastAPI
构建，按填写的秒数做真实 UDP SIP 寻线演练。

## 它做什么

1. 在 `/docs`（Swagger UI）填写 2～6 台样例分机各自的振铃秒数、总时限，以及最多
   同时振铃几台。
2. 先做可行性排程：把每台分机的振铃时段放进总时限内，任何时刻同时振铃的分机数
   不超过上限。这是一个精确的非抢占式排程（每台分机就是一个作业，容量就是并行
   机台数），有解才拨号。
3. **无解时不发任何 SIP 包**，返回 422 并用中文说明原因、总需求/供给秒数，以及
   最短可行方案需要多少秒。
4. 有解时按排程通过真实 UDP 向本地样例分机发送 SIP：`INVITE → 180 → ...`。
   - 首台分机在**自己的振铃时段内**接听后：立即停拨还未拨出的分机，向仍在振铃的
     分支发送 `CANCEL`。
   - 未被选中的分支即使在取消之后才回 `200 OK` 给 INVITE，演练台也会补发 `ACK`
     和 `BYE`（样例分机支持"CANCEL 时恰好回 INVITE 的 200"的竞态行为）。
5. 查询接口返回接通分机、每台话机是否仍在通话、各分机**起铃次数**，以及两段链路
   （主叫↔中继、中继↔分机）实际收发的每一条信令。

## SIP 中继与 TCP 断线续演

可选在请求里带 `trunk` 启用一条 SIP 中继（中继演练必须恰好选**两台**本地分机）：

```
主叫(Drill)  <── 一条真实 TCP 连接 ──>  SipTrunk  <── UDP ──>  两台样例分机
```

- 主叫与中继**共用同一条 TCP 连接**，中继再通过 UDP 与分机收发 SIP。
- TCP 侧按 `Content-Length` 做流式组帧（`SipStreamDeframer`），无论网络把报文
  拆成多小的段、还是把多条报文粘在一次读取里，都能还原出完整 SIP 报文。
- 可配置唯一一次断线：
  - `before_invite`：在指定分机的 INVITE **转发到 UDP 之前**断开 TCP（该 INVITE
    未送达）；
  - `after_invite`：先把该 INVITE 转发到 UDP（分机照常振铃/接听），在应答回传前
    断开 TCP。
- 断线期间中继**同时关闭 TCP 监听**，主叫的重连在断线时长内会被拒绝，到点后监听
  在原端口恢复，主叫自动重连。
- 断线期间分机在 UDP 侧照常振铃和接听；中继把这期间收到的 UDP 应答**缓存**，重连
  后按原顺序回放（信令里带 `buffered_during_outage` 标记）。
- 重连后续演规则：
  - 沿用原排程；已响过的分机不会再响（分机对 INVITE 重传只重发上一条应答，
    `ring_count` 不重复增长）。
  - 重连先 FIFO 结清断线时未送达的 `CANCEL`/`ACK`/`BYE`；
  - 再用中继回送的带内对账标记（实际已转发 INVITE 的 Call-ID 集合）核对：只有
    **从未被中继转发、且原振铃时段尚未结束、且未被取消**的 INVITE 才补发；原时段
    已结束的不补发。
  - 只有在**原振铃时段内**到达主叫、且该分支尚未取消的接听 200 才会接通；迟到的
    200 不接通，但仍补发 `ACK` 再发 `BYE` 收尾。
- 接通后仍可用原 `POST /api/drills/{id}/hangup` 挂断；不带 `trunk` 的演练仍是
  原来的主叫直连 UDP，行为不变。

中继请求示例：

```json
{
  "extensions": [
    {"extension": "101", "ring_seconds": 10, "behavior": "answer", "answer_after_seconds": 2},
    {"extension": "102", "ring_seconds": 10, "behavior": "no_answer"}
  ],
  "total_limit_seconds": 40,
  "max_concurrent": 1,
  "trunk": {
    "outage_extension": "102",
    "outage_mode": "after_invite",
    "outage_duration_seconds": 2
  }
}
```

`GET /api/drills/{id}` 在中继演练时额外返回：

- `transport`（`tcp-trunk` / `direct-udp`）、`tcp_link`（连接/重连次数、本地端口）、
  `trunk`（中继状态、断线事件、已转发 INVITE、缓存条数）；
- `trunk_signaling`：中继↔分机这段链路的实收信令（区分 `trunk-tcp`/`trunk-udp`、
  发送/接收方向、是否断线缓存）；
- 每台分机的 `ring_count`（起铃次数）与 `invite_redelivered`（INVITE 是否补发）。


## 样例分机行为

每台分机可设置为：

- `no_answer`：一直响铃不接，收到 `CANCEL` 回 `200`，并给 INVITE 回 `487`。
- `answer`：收到 INVITE 后第 `answer_after_seconds` 秒接听（须小于振铃秒数）。
- `answer_on_cancel`：收到 `CANCEL` 时恰好给仍在等待的 INVITE 回 `200 OK`，
  用来演练竞态下的补 `ACK` + `BYE`。

## 快速启动（docker compose）

```bash
docker compose up --build
```

打开 <http://localhost:8000/docs> 调接口，或 <http://localhost:8000/> 使用网页端。

> 位置：样例分机与呼叫方都是容器内的本地 UDP 端点（绑定 `127.0.0.1` 的随机端口），
> 不依赖外部 SIP 网络。

## 本地运行

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload
```

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/drills/plan` | 只校验排程，不拨号 |
| POST | `/api/drills` | 排程并开始真实拨号；无解返回 422 且不拨号 |
| GET | `/api/drills/{id}` | 接通分机、各分机是否在通话、信令记录 |
| POST | `/api/drills/{id}/hangup` | 对已接通通话发 BYE |
| GET | `/docs` | Swagger UI |

请求示例：

```json
{
  "extensions": [
    {"extension": "101", "ring_seconds": 20, "behavior": "answer", "answer_after_seconds": 8},
    {"extension": "102", "ring_seconds": 15, "behavior": "no_answer"},
    {"extension": "103", "ring_seconds": 10, "behavior": "answer_on_cancel"}
  ],
  "total_limit_seconds": 60,
  "max_concurrent": 2
}
```

`POST /api/drills` 成功返回 `201` 与 `drill_id`/`plan`。无解时 `422` 的 `detail`
形如：

```json
{
  "feasible": false,
  "reason": "total ringing demand is 40s, but 1 concurrent line(s) for 30s only provide 30s",
  "demand_seconds": 40,
  "supply_seconds": 30,
  "shortest_possible_seconds": 40,
  "example_optimal_lanes": [...]
}
```

`GET /api/drills/{id}` 返回 `status`（`running`/`connected`/`no_answer`/`ended`）、
`connected_extension`、每台分机的 `state`/`still_in_call`/`ring_count`/
`ring_seconds_observed`，以及 `signaling` 数组中按时间排序的实际收发报文（含原始
SIP 文本）。中继演练另含 `trunk_signaling` 第二段链路信令。

## 排程语义

- 所有振铃窗口都落在 `[0, total_limit_seconds]` 内。
- 每台分机恰好响够配置的秒数。
- 任一时刻同时振铃的分机数 ≤ `max_concurrent`。
- 求解器对 2～6 台分机做精确分支限界，因此无解时给出的"最短可行秒数"是可证的
  最小值，而不是启发式估计。

## 测试

```bash
pip install pytest pytest-asyncio httpx
pytest
```

测试覆盖：排程与穷举结果逐例对照、SIP 报文编解码、真实 UDP 演练（接听停拨、
无接听响满时长、迟到 200 补 ACK+BYE）、TCP 粘包/拆包组帧，以及中继两种断线
（转发前 / 转发后）下的重连续演、INVITE 补发与不补发、断线 CANCEL 结清、缓存
应答回放、窗口内/窗口外接听判定，和 HTTP 接口。

对运行中的服务做端到端核对：

```bash
python scripts/smoke_test.py          # 原直连 UDP 演练
python scripts/trunk_smoke_test.py    # 中继两处断线（before_invite / after_invite）
```
