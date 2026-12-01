"""保持/恢复：媒体协商搭在过半刷新上，经真实 SIP/UDP re-INVITE 完成。"""
import pytest
import pytest_asyncio

from app.engine import DrillEngine
from app.sip import (SESSION_EXPIRES, REFRESH_INTERVAL, parse_message,
                     parse_sdp_direction)
from tests.test_engine import _find_free_ports, _raw_packets


@pytest_asyncio.fixture
async def engine():
    ext_port, peer_port = _find_free_ports(2)
    eng = DrillEngine("127.0.0.1", ext_port, peer_port)
    await eng.start()
    try:
        yield eng
    finally:
        eng.stop()


async def _dial(eng):
    await eng.dial()
    return eng.call


def _invites(eng, call_id=None):
    return [
        parse_message(e.raw.encode()) for e in eng.logs
        if e.raw.startswith("INVITE ")
        and (call_id is None or parse_message(e.raw.encode()).call_id == call_id)
    ]


def _acks(eng):
    return [parse_message(e.raw.encode()) for e in eng.logs
            if e.raw and e.raw.startswith("ACK ")]


# ---------- 1. 选保持：不立即发 INVITE，下一次过半刷新才协商 ----------
@pytest.mark.asyncio
async def test_hold_waits_for_next_half_refresh_and_shares_invite(engine):
    call = await _dial(engine)
    before = len(_invites(engine, call.call_id))
    snap = await engine.request_hold()
    assert snap["call"]["media_pending"] == "inactive"
    assert snap["call"]["media_confirmed"] == "sendrecv"
    # 请求随后被受理，但不单独发 INVITE
    assert len(_invites(engine, call.call_id)) == before
    assert engine.clock == 0

    await engine.advance(REFRESH_INTERVAL)  # t=45 过半刷新
    call = engine.call
    # 刷新与媒体协商共用同一笔 re-INVITE
    new_invites = _invites(engine, call.call_id)[before:]
    assert len(new_invites) == 1
    invite = new_invites[0]
    assert invite.session_expires == SESSION_EXPIRES            # 仍是刷新
    assert parse_sdp_direction(invite.body) == "inactive"       # 兼作媒体协商
    # 收到对应 200 OK 后才切换方向
    assert call.media_confirmed == "inactive"
    assert call.media_pending is None
    assert call.media_offer_cseq is None
    # 对端 200 OK 的 SDP 确实回显 inactive（真实回包，不是本地假设）
    ok_raw = [e.raw for e in engine.logs
              if e.raw.startswith("SIP/2.0 200")
              and f"CSeq: {invite.cseq} INVITE" in e.raw][0]
    assert parse_sdp_direction(parse_message(ok_raw.encode()).body) == "inactive"
    # 期限照常从收包时刻续期
    assert call.deadline == pytest.approx(REFRESH_INTERVAL + SESSION_EXPIRES)
    # 对 200 OK 回了 ACK，且沿用同一对话
    refresh_ack = [a for a in _acks(engine)
                   if a.call_id == call.call_id and a.cseq == invite.cseq]
    assert refresh_ack


# ---------- 2. 选恢复：下一次刷新以 sendrecv 重新协商 ----------
@pytest.mark.asyncio
async def test_resume_renegotiates_sendrecv_on_next_refresh(engine):
    call = await _dial(engine)
    await engine.request_hold()
    await engine.advance(REFRESH_INTERVAL)          # t=45 -> inactive
    assert call.media_confirmed == "inactive"
    hold_deadline = call.deadline                   # 135

    snap = await engine.request_resume()
    assert snap["call"]["media_pending"] == "sendrecv"
    assert snap["call"]["media_confirmed"] == "inactive"
    # 恢复请求仍排队，等下一轮刷新；不因请求本身续期
    await engine.advance(1)                          # t=46
    assert call.media_confirmed == "inactive"
    assert call.deadline == pytest.approx(hold_deadline)

    await engine.advance(REFRESH_INTERVAL - 1)       # t=90 下一刷新点
    assert call.media_confirmed == "sendrecv"
    assert call.media_pending is None
    invites = _invites(engine, call.call_id)
    assert parse_sdp_direction(invites[-1].body) == "sendrecv"
    assert invites[-1].session_expires == SESSION_EXPIRES


# ---------- 3. 无变更时不会重复排队；排队可在发出前撤销 ----------
@pytest.mark.asyncio
async def test_redundant_request_is_noop(engine):
    await _dial(engine)
    await engine.request_resume()   # 已经是 sendrecv
    assert engine.call.media_pending is None
    await engine.request_hold()
    assert engine.call.media_pending == "inactive"
    await engine.request_resume()   # 发出前撤销
    assert engine.call.media_pending is None
    await engine.advance(REFRESH_INTERVAL)
    # 撤销后刷新不携带媒体变更
    calls = _invites(engine, engine.call.call_id)
    assert parse_sdp_direction(calls[-1].body) == "sendrecv"
    assert not any(r.media for r in engine.call.refreshes.values())
    await engine.request_hold()
    await engine.advance(REFRESH_INTERVAL)
    await engine.request_hold()     # 已经是 inactive
    assert engine.call.media_pending is None


# ---------- 4. 488 拒绝：保留原方向，本轮尚未续期则补发刷新 ----------
@pytest.mark.asyncio
async def test_488_keeps_original_direction_and_retries_refresh(engine):
    call = await _dial(engine)
    await engine.set_reject_media(True)             # 持续拒绝
    await engine.request_hold()
    await engine.advance(REFRESH_INTERVAL)          # t=45 协商被 488
    call = engine.call

    assert call.media_confirmed == "sendrecv"       # 原方向保留
    assert call.media_pending == "inactive"         # 变更仍排队
    assert call.last_media_reject["status"] == 488
    assert call.last_media_reject["requested"] == "inactive"
    assert call.ended is False

    # 被拒的 re-INVITE 通过 488 最终答复收了 ACK
    rejected = [r for r in call.refreshes.values() if r.rejected]
    assert rejected and rejected[0].status == 488
    assert any(a.cseq == rejected[0].cseq for a in _acks(engine))
    # 本轮尚未续期 → 补发一笔不改方向的刷新，且已获 200 OK 续期
    retried = [r for r in call.refreshes.values() if r.retry and r.answered]
    assert retried, "488 后必须在本轮期限内补发刷新"
    assert retried[0].direction == "sendrecv"
    assert call.deadline == pytest.approx(REFRESH_INTERVAL + SESSION_EXPIRES)

    # 补发刷新也只是一笔在途 INVITE
    assert call.outstanding_cseq is None


# ---------- 5. 只拒一次：下一轮刷新重新协商并成功 ----------
@pytest.mark.asyncio
async def test_reject_once_then_success_on_later_refresh(engine):
    call = await _dial(engine)
    await engine.set_reject_media(True, once=True)
    await engine.request_hold()
    await engine.advance(REFRESH_INTERVAL)          # t=45 -> 488 + 补发刷新
    assert call.media_confirmed == "sendrecv"
    assert call.media_pending == "inactive"

    await engine.advance(REFRESH_INTERVAL)          # t=90 下一刷新点
    assert call.media_confirmed == "inactive"
    assert call.media_pending is None


# ---------- 6. 暂扣成功答复：期间时钟可推进，到期释放分机 ----------
@pytest.mark.asyncio
async def test_parked_media_answer_allows_clock_advance_and_expiry(engine):
    call = await _dial(engine)
    await engine.set_hold(True)
    await engine.request_hold()
    await engine.advance(REFRESH_INTERVAL)          # t=45 协商答复被暂扣
    assert engine.snapshot()["parked_count"] == 1
    assert call.media_confirmed == "sendrecv"       # 未收到答复，不切换
    assert call.media_pending == "inactive"
    assert call.deadline == pytest.approx(SESSION_EXPIRES)

    await engine.advance(REFRESH_INTERVAL)          # t=90 到期
    assert call.ended is True
    assert engine.ext_state == "idle"
    # 到期后待确认方向作废，不再有待办
    assert call.media_pending is None
    assert call.media_confirmed == "sendrecv"
    bye = parse_message([e.raw for e in engine.logs
                         if e.raw.startswith("BYE")][0].encode())
    assert bye.call_id == call.call_id


# ---------- 7. 迟来的成功答复：按原对话 ACK，方向与期限不变 ----------
@pytest.mark.asyncio
async def test_late_media_answer_acked_and_direction_unchanged(engine):
    old_call = await _dial(engine)
    old_call_id = old_call.call_id
    await engine.set_hold(True)
    await engine.request_hold()
    await engine.advance(REFRESH_INTERVAL)          # t=45 暂扣
    parked_cseq = [p.cseq for p in engine.parked][0]
    await engine.advance(REFRESH_INTERVAL)          # t=90 到期
    assert old_call.ended is True
    assert old_call.media_confirmed == "sendrecv"

    await engine.release_parked()                   # 迟到答复
    acked = [a for a in _acks(engine)
             if a.call_id == old_call_id and a.cseq == parked_cseq]
    assert acked, "迟到的成功答复必须按原对话回 ACK"
    assert old_call.ended is True
    assert old_call.media_confirmed == "sendrecv"   # 不因迟到答复切换方向

    # 新通话立即建立，方向与期限独立
    snap = await engine.dial()
    new_call = engine.call
    assert new_call.call_id != old_call_id
    assert new_call.media_confirmed == "sendrecv"
    assert new_call.deadline == pytest.approx(engine.clock + SESSION_EXPIRES)
    # 再重发旧答复，仍按旧对话 ACK，新通话不受影响
    new_deadline = new_call.deadline
    await engine.resend_last_answer()
    assert engine.call.deadline == pytest.approx(new_deadline)
    assert engine.call.media_confirmed == "sendrecv"


# ---------- 8. 补发的刷新不得与在途 INVITE 并发 ----------
@pytest.mark.asyncio
async def test_only_one_outstanding_invite_per_dialog(engine):
    call = await _dial(engine)
    await engine.set_hold(True)
    await engine.request_hold()
    await engine.advance(REFRESH_INTERVAL)          # t=45 媒体 re-INVITE 被暂扣
    assert call.outstanding_cseq is not None
    assert len([r for r in call.refreshes.values() if not r.answered]) == 1
    invites_before = len(_invites(engine, call.call_id))
    await engine.advance(1)                          # 暂扣期间继续推进
    assert len(_invites(engine, call.call_id)) == invites_before
    assert call.outstanding_cseq is not None
