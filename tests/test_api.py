"""FastAPI 路由层冒烟测试（ASGI 直连，不占网络端口）。"""
import socket

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app import main as main_mod
from app.main import app
from app.engine import DrillEngine
from app.sip import REFRESH_INTERVAL


def _free_port():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


@pytest_asyncio.fixture
async def client():
    # 换成随机端口引擎，避免与引擎测试的端口冲突
    eng = DrillEngine("127.0.0.1", _free_port(), _free_port())
    main_mod.engine = eng
    await eng.start()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://drill") as c:
        yield c
    eng.stop()


async def test_full_drill_flow_via_api(client):
    c = client
    # 首页
    r = await c.get("/")
    assert r.status_code == 200
    assert "SIP" in r.text

    # 初始状态
    r = await c.get("/api/state")
    assert r.status_code == 200
    assert r.json()["ext_state"] == "idle"
    assert r.json()["session_expires"] == 90

    # 拨号
    r = await c.post("/api/dial", json={})
    assert r.status_code == 200
    snap = r.json()
    assert snap["ext_state"] == "in-call"
    assert snap["call"]["deadline"] == 90

    # 忙线再拨 → 409
    r = await c.post("/api/dial", json={})
    assert r.status_code == 409

    # 推进到过半：自动刷新，期限被重置到 135
    r = await c.post("/api/advance", json={"seconds": REFRESH_INTERVAL})
    snap = r.json()
    assert snap["clock"] == 45
    assert snap["call"]["deadline"] == 135
    assert snap["call"]["refreshes"][0]["answered"] is True

    # 重复答复不延长
    deadline = snap["call"]["deadline"]
    r = await c.post("/api/resend", json={})
    assert r.status_code == 200
    assert r.json()["call"]["deadline"] == deadline

    # 暂扣 → 到期 → BYE + 释放
    await c.post("/api/hold", json={"hold": True})
    await c.post("/api/advance", json={"seconds": REFRESH_INTERVAL})  # 90 暂扣
    r = await c.post("/api/advance", json={"seconds": REFRESH_INTERVAL})  # 135 到期
    snap = r.json()
    assert snap["call"]["state"] == "ended"
    assert snap["ext_state"] == "idle"
    assert snap["ended_calls"][0]["end_reason"] == "session-expired"

    # 迟到答复放行：补 ACK，旧通话仍结束
    r = await c.post("/api/release-parked", json={})
    assert r.status_code == 200
    assert any("迟到" in e["summary"] for e in r.json()["logs"])
    assert r.json()["call"]["state"] == "ended"

    # 立即开新通话
    r = await c.post("/api/dial", json={})
    assert r.status_code == 200
    snap = r.json()
    assert snap["ext_state"] == "in-call"
    assert snap["call"]["state"] == "active"

    # 非法参数
    r = await c.post("/api/advance", json={"seconds": 0})
    assert r.status_code == 422

    # 重置
    r = await c.post("/api/reset", json={})
    assert r.json()["clock"] == 0
    assert r.json()["ext_state"] == "idle"


async def test_media_hold_resume_via_api(client):
    c = client
    await c.post("/api/dial", json={})

    # 保持请求只排队，不立刻发 INVITE
    r = await c.post("/api/media/hold", json={})
    assert r.status_code == 200
    snap = r.json()
    assert snap["call"]["media_pending"] == "inactive"
    assert snap["call"]["media_confirmed"] == "sendrecv"

    # 过半刷新时一并协商
    snap = (await c.post("/api/advance", json={"seconds": REFRESH_INTERVAL})).json()
    assert snap["call"]["media_confirmed"] == "inactive"
    assert snap["call"]["media_pending"] is None
    assert snap["call"]["deadline"] == 135
    offer = next(r for r in snap["call"]["refreshes"] if r["media"])
    assert offer["direction"] == "inactive" and offer["answered"] is True

    # 恢复也走刷新
    snap = (await c.post("/api/media/resume", json={})).json()
    assert snap["call"]["media_pending"] == "sendrecv"
    snap = (await c.post("/api/advance", json={"seconds": REFRESH_INTERVAL})).json()
    assert snap["call"]["media_confirmed"] == "sendrecv"

    # 无通话时请求协商 → 409
    await c.post("/api/hold", json={"hold": True})           # 之后刷新不再续期
    r = await c.post("/api/advance", json={"seconds": 200})  # 到期释放
    assert r.json()["ext_state"] == "idle"
    r = await c.post("/api/media/hold", json={})
    assert r.status_code == 409


async def test_reject_media_via_api(client):
    c = client
    await c.post("/api/dial", json={})
    r = await c.post("/api/reject-media", json={"reject": True, "once": False})
    assert r.json()["reject_media_offer"] is True

    await c.post("/api/media/hold", json={})
    snap = (await c.post("/api/advance", json={"seconds": REFRESH_INTERVAL})).json()
    call = snap["call"]
    assert call["media_confirmed"] == "sendrecv"
    assert call["media_pending"] == "inactive"
    assert call["last_media_reject"]["status"] == 488
    assert any(r["rejected"] and r["status"] == 488 for r in call["refreshes"])
    assert any(r["retry"] and r["answered"] for r in call["refreshes"])
    assert any("488" in e["summary"] for e in snap["logs"])
