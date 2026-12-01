# SIP 会话计时器演练（值班分机失联释放）

用 FastAPI + 两个本地 SIP/UDP 端点演练「对端失联后值班分机及时腾出接下一通」。
所有信令都是 **真实 UDP 数据报**（同机回环，两个独立 socket 互发），
时间由网页上的 **虚拟演练时钟** 驱动，不依赖真实墙钟。

## 演练规则（已实现）

- `Session-Expires` 固定 **90 秒**，INVITE 与 200 OK 均携带该头（`refresher=uac`）。
- 每轮过半（**45 秒**）值班分机自动发 **re-INVITE** 刷新会话。
- 只有在 **到期前** 收到与本轮 re-INVITE 对应的 **首个 200 OK**，才从 **收包时刻** 重新计时 90 秒。
- 同一 CSeq 的 **重复 200 OK 照常回 ACK，但不延长** 会话期限。
- 到期瞬间立即发 **BYE**、对端回 200 OK，分机 **立即释放为 idle**，可马上拨新通话。
- 旧刷新的 200 OK 在通话结束后才到：仍按 **原通话回 ACK**，旧通话保持结束，
  已建立的新通话期限完全不受影响。
- 对端刷新答复可 **暂扣 / 放行 / 重发**（初始 INVITE 的应答不受暂扣开关影响）。

## 目录结构

```
app/
  sip.py            # SIP 文本消息构造/解析（INVITE/ACK/BYE/200 OK + SDP）
  engine.py         # 双 UDP 端点、虚拟时钟、计时器/刷新/暂扣/迟到答复逻辑
  main.py           # FastAPI 路由（控制 API + 静态网页）
  static/index.html # 演练网页
tests/              # pytest 自测（引擎 8 例 + API 冒烟 1 例）
Dockerfile
docker-compose.yml
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

端口：

| 端口 | 用途 |
| --- | --- |
| 8000/tcp | 演练网页与控制 API |
| 5060/udp | 值班分机 1000（容器内 127.0.0.1:5060） |
| 5061/udp | 对端 2000（容器内 127.0.0.1:5061） |

两个 SIP 端点在容器内经回环互发真实数据报；UDP 端口映射到宿主机仅为便于抓包观察。
可用环境变量 `SIP_HOST / EXT_PORT / PEER_PORT` 调整。

## 网页可做什么

- 拨号（可填对端 URI，留空用内置对端 2000）。
- 推进演练时钟（自定义秒数或 +1/+5/+45/+90 快捷按钮）。
- 一键暂扣 / 放行对端的刷新 200 OK，或重发上一条答复（模拟重复/迟到答复）。
- 查看实收信令（每条可展开原始 SIP 文本）、分机状态、会话期限进度条、各轮刷新状态。
- 重置演练。

## 控制 API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/state` | 时钟、分机、通话、信令日志全量快照 |
| POST | `/api/dial` | 拨号建链 `{"target": ""}` |
| POST | `/api/advance` | 推进虚拟时钟 `{"seconds": 45}` |
| POST | `/api/hold` | 暂扣开关 `{"hold": true}` |
| POST | `/api/release-parked` | 放行全部暂扣答复 |
| POST | `/api/resend` | 重发对端最近一条刷新 200 OK |
| POST | `/api/reset` | 重置演练 |

## 本地自测

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt pytest pytest-asyncio httpx
pytest -q
```

覆盖场景：

1. 拨号建链，真实 UDP 往返，Session-Expires=90，ACK 沿用同一对话标签。
2. 过半自动 re-INVITE，到期前收到对应 200 OK 才从收包时刻重新计时。
3. 重复 200 OK 不延长（仍补 ACK）。
4. 刷新答复暂扣到到期：发 BYE、对端回 200 OK、分机释放为 idle。
5. 到期后旧 200 OK 才到：按原通话补 ACK、旧通话不复活；新通话期限独立。
6. 恰在到期点到达的答复不续命（严格「到期前」语义）。
7. 忙线禁止再拨，到期释放后可立即新拨。
8. 旁证真实 UDP：socket 真实绑定、`sendto` 实发数据报且对端真实收到处理。
9. API 层端到端冒烟（含 409/422 错误路径）。

## 设计说明与边界

- 虚拟时钟只在调用 `/api/advance` 时前进，1 秒一拍，到期判定优先于刷新判定，
  保证「同一时刻先到期则答复也救不回来」的确定语义。
- 等待 loopback 数据报落地使用墙钟条件等待（带 2s 超时），**不推进虚拟时钟**，
  因此信令往返不影响计时基准。
- 已结束通话会归档（`ended_calls`），用于匹配迟到答复并按原对话回 ACK。
- 这是教学/演练用的最小 SIP 实现：无鉴权、无事务层重传、无 1xx 临时响应、
  不支持真实话机注册对接；对端行为由网页控制（暂扣/重发）以复现失联场景。
