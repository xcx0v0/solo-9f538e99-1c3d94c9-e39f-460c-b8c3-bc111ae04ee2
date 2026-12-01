"""演练引擎：值班分机与对端两个本地 SIP/UDP 端点。

要点
----
* 两个真实 UDP socket（分机 ext、对端 peer），互发真实数据报。
* 虚拟时钟由网页推进；只有推进时才检查“过半刷新 / 到期 BYE”。
* Session-Expires 固定 90 秒；每轮过半（45s）分机发 re-INVITE。
* 仅在到期前收到“本轮刷新对应的 200 OK”才从收包时刻重新计时；
  同一 CSeq 的重复答复不延长。
* 保持/恢复不单独发 INVITE：只在下一轮过半刷新时，把 SDP 方向变更
  搭在同一笔 re-INVITE 上（inactive / sendrecv），收到对应 200 OK 才切换。
* 同一对话同一时刻只等一笔 INVITE 的最终答复。
* 对端可用 488 拒绝媒体变更（原方向保留），也可暂扣成功答复；
  被拒后若本轮尚未续期，立即补发一笔不改方向的刷新 re-INVITE。
* 到期立即 BYE 并释放分机；旧刷新迟到的 200 OK 仍按原通话回 ACK，
  但旧通话保持结束，新通话期限与媒体方向不受影响。
"""
from __future__ import annotations

import asyncio
import itertools
import time
from dataclasses import dataclass, field
from typing import Optional

from . import sip
from .sip import (SESSION_EXPIRES, REFRESH_INTERVAL, SipMessage,
                  parse_message, parse_sdp_direction)

EXT_USER = "1000"
PEER_USER = "2000"
MAX_LOG = 500

HOLD_DIRECTION = "inactive"
TALK_DIRECTION = "sendrecv"


@dataclass
class Refresh:
    cseq: int
    sent_at: float
    direction: str = TALK_DIRECTION   # 这笔 re-INVITE 的 SDP 方向
    media: bool = False               # 是否携带保持/恢复协商
    answered: bool = False            # 首个对应 200 OK 收到后置 True，重复不再生效
    rejected: bool = False            # 收到 488 等最终失败答复
    status: Optional[int] = None
    retry_sent: bool = False          # 488 后是否已登记补发“不改方向”的刷新
    retry: bool = False               # 本笔本身就是 488 后的补发刷新


@dataclass
class ParkedAnswer:
    raw: bytes
    call_id: str
    cseq: int
    direction: str
    status: int = 200


@dataclass
class Call:
    call_id: str
    peer_uri: str
    started_at: float               # 初始 200 OK 到达时刻（虚拟时钟）
    deadline: float                 # 当前到期时刻
    last_refresh_at: float          # 最近一次有效刷新的收包时刻
    ext_tag: str                    # 初始 INVITE 的 From-tag，ACK 须沿用
    last_cseq: int = 0
    next_cseq: int = 3              # 初始 INVITE/ACK 已用 1，下一笔请求从 3 起
    refreshes: dict[int, Refresh] = field(default_factory=dict)
    last_peer_answer: Optional[bytes] = None  # 对端最近一次刷新 200 OK，供重发
    media_confirmed: str = TALK_DIRECTION     # 已确认的在用方向
    media_pending: Optional[str] = None       # 待下一次过半刷新协商的方向
    media_pending_since: Optional[float] = None
    media_offer_cseq: Optional[int] = None    # 正在等答复的媒体提议 CSeq
    last_media_reject: Optional[dict] = None
    outstanding_cseq: Optional[int] = None    # 同一对话仅一笔未定 INVITE
    pending_retry_at: Optional[float] = None  # 488 后待补发的刷新点
    ended: bool = False
    end_reason: str = ""


@dataclass
class LogEntry:
    seq: int
    t: float                        # 虚拟时钟
    wall: float                     # 真实墙上时间
    direction: str                  # ext->peer / peer->ext / engine
    protocol: str                   # SIP / EVENT
    summary: str
    raw: str
    call_id: str = ""


class _DatagramProtocol(asyncio.DatagramProtocol):
    def __init__(self, name: str, on_receive):
        self.name = name
        self._on_receive = on_receive
        self.transport: Optional[asyncio.DatagramTransport] = None

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        self._on_receive(self.name, data, addr)


class DrillEngine:
    def __init__(self, host: str = "127.0.0.1",
                 ext_port: int = 5060, peer_port: int = 5061):
        self.host = host
        self.ext_port = ext_port
        self.peer_port = peer_port
        self.ext_uri = f"sip:{EXT_USER}@{host}:{ext_port}"
        self.peer_uri = f"sip:{PEER_USER}@{host}:{peer_port}"

        self.clock = 0.0
        self._seq = itertools.count(1)
        self.logs: list[LogEntry] = []
        self.call: Optional[Call] = None          # 当前通话（结束后仍保留）
        self.ended_calls: dict[str, Call] = {}    # 已结束通话归档，供迟到答复匹配
        self._last_answer_call_id: Optional[str] = None
        self.ext_state = "idle"                   # idle / ringing / in-call
        self.hold_peer_answers = False
        self.reject_media_offer = False           # 对端是否用 488 拒绝媒体变更
        self.reject_next_media_offer = False      # 仅拒绝下一次媒体变更（一次性）
        self.parked: list[ParkedAnswer] = []      # 被暂扣的对端最终答复（200/488）
        self._transports: dict[str, asyncio.DatagramTransport] = {}
        self._lock = asyncio.Lock()
        # 对端侧按 Call-ID 记录对话（to-tag）与已确认媒体方向，通话结束后保留
        self._peer_dialogs: dict[str, SipMessage] = {}
        self._peer_direction: dict[str, str] = {}

    # ---------- socket 生命周期 ----------
    async def start(self):
        loop = asyncio.get_running_loop()
        ext_t, _ = await loop.create_datagram_endpoint(
            lambda: _DatagramProtocol("ext", self._on_receive),
            local_addr=(self.host, self.ext_port),
        )
        peer_t, _ = await loop.create_datagram_endpoint(
            lambda: _DatagramProtocol("peer", self._on_receive),
            local_addr=(self.host, self.peer_port),
        )
        self._transports["ext"] = ext_t
        self._transports["peer"] = peer_t

    def stop(self):
        for t in self._transports.values():
            t.close()
        self._transports.clear()

    # ---------- 基础工具 ----------
    def _log(self, direction: str, protocol: str, summary: str,
             raw: str, call_id: str = ""):
        self.logs.append(LogEntry(
            seq=next(self._seq), t=self.clock, wall=time.time(),
            direction=direction, protocol=protocol,
            summary=summary, raw=raw, call_id=call_id,
        ))
        if len(self.logs) > MAX_LOG:
            del self.logs[: len(self.logs) - MAX_LOG]

    def _send(self, sender: str, pkt: bytes):
        dst = (self.host, self.peer_port if sender == "ext" else self.ext_port)
        self._transports[sender].sendto(pkt, dst)

    async def _drain(self):
        """让 loopback 上已入队的数据报被协议层投递并处理完。"""
        await asyncio.sleep(0)
        await asyncio.sleep(0)

    async def _wait_for(self, predicate, timeout: float = 2.0,
                        step: float = 0.005) -> bool:
        """墙钟等待某条件成立，期间不推进虚拟时钟。"""
        deadline = time.monotonic() + timeout
        while not predicate():
            if time.monotonic() >= deadline:
                return False
            await asyncio.sleep(step)
        return True

    def _count_acks(self) -> int:
        return sum(
            1 for e in self.logs
            if e.raw and e.raw.startswith("ACK ")
        )

    # ---------- 对外操作（均由 FastAPI 路由 await） ----------
    async def dial(self, target: str = "") -> dict:
        async with self._lock:
            if self.ext_state != "idle":
                raise RuntimeError("值班分机忙线中，请先结束当前通话")
            call_id = f"drill-{int(time.time() * 1000)}-{next(self._seq)}@drill"
            tag = f"ext-tag-{next(self._seq)}"
            ruri = target or self.peer_uri
            invite = sip.build_request(
                "INVITE", ruri,
                via_host=self.host, via_port=self.ext_port,
                from_uri=self.ext_uri, to_uri=ruri,
                call_id=call_id, cseq=1, from_tag=tag,
                contact=self.ext_uri, session_expires=SESSION_EXPIRES,
                sdp_owner=tag,
            )
            self.ext_state = "ringing"
            self._log("ext->peer", "SIP", "INVITE（初始呼叫，Session-Expires=90）",
                      invite.decode(), call_id)
            self._send("ext", invite)
            ok = await self._wait_for(
                lambda: self.call is not None and self.call.call_id == call_id)
            if not ok:
                self.ext_state = "idle"
                raise RuntimeError("对端未应答 INVITE")
            return self.snapshot()

    async def advance(self, seconds: float) -> dict:
        async with self._lock:
            if seconds < 0:
                raise ValueError("时钟不能倒退")
            target = self.clock + seconds
            # 1 秒粒度逐拍推进，保证同刻事件顺序确定
            step = 1.0 if seconds >= 1 else seconds
            guard = 0
            while self.clock < target - 1e-9 and guard < 100000:
                guard += 1
                nxt = min(self.clock + step, target)
                self.clock = nxt
                await self._tick()
            return self.snapshot()

    async def set_hold(self, hold: bool) -> dict:
        async with self._lock:
            self.hold_peer_answers = hold
            self._log("engine", "EVENT",
                      f"对端最终答复已{'暂扣' if hold else '放行（即时答复）'}",
                      "")
            return self.snapshot()

    async def set_reject_media(self, reject: bool, once: bool = False) -> dict:
        """设置对端是否拒绝媒体变更：持续拒绝，或只拒下一次。"""
        async with self._lock:
            if reject and once:
                self.reject_next_media_offer = True
                self._log("engine", "EVENT",
                          "对端将拒绝下一次媒体变更（488），之后恢复应答", "")
            else:
                self.reject_media_offer = reject
                self.reject_next_media_offer = False
                self._log("engine", "EVENT",
                          f"对端媒体变更策略：{'一律 488 拒绝' if reject else '接受'}",
                          "")
            return self.snapshot()

    async def _request_direction(self, direction: str) -> dict:
        async with self._lock:
            call = self.call
            if call is None or call.ended or self.ext_state != "in-call":
                raise RuntimeError("当前没有可协商媒体的通话")
            wanted = HOLD_DIRECTION if direction == "hold" else TALK_DIRECTION
            if call.media_confirmed == wanted:
                if call.media_offer_cseq is not None:
                    # 在途提议不受影响；把“回到当前方向”记为撤销标记，答复落定后清除
                    call.media_pending = wanted
                    call.media_pending_since = self.clock
                    self._log("engine", "EVENT",
                              f"已请求撤销在途媒体变更，待答复落定后保持 {wanted}",
                              "", call.call_id)
                elif call.media_pending is not None:
                    call.media_pending = None
                    call.media_pending_since = None
                    self._log("engine", "EVENT",
                              f"撤销待确认的媒体变更，保持已确认方向 {wanted}",
                              "", call.call_id)
                else:
                    self._log("engine", "EVENT",
                              f"媒体方向已是 {wanted}，无需协商",
                              "", call.call_id)
                return self.snapshot()
            call.media_pending = wanted
            call.media_pending_since = self.clock
            target = "保持（inactive）" if wanted == HOLD_DIRECTION else "恢复（sendrecv）"
            self._log("engine", "EVENT",
                      f"已排队媒体变更：{target}，将搭在下一轮过半刷新的 re-INVITE 上",
                      "", call.call_id)
            return self.snapshot()

    async def request_hold(self) -> dict:
        return await self._request_direction("hold")

    async def request_resume(self) -> dict:
        return await self._request_direction("resume")

    async def release_parked(self) -> dict:
        async with self._lock:
            if not self.parked:
                self._log("engine", "EVENT", "没有暂扣中的答复", "")
            else:
                self._log("engine", "EVENT",
                          f"放行 {len(self.parked)} 个暂扣的对端最终答复", "")
                queued = self.parked
                self.parked = []
                acks_before = self._count_acks()
                for item in queued:
                    self._send("peer", item.raw)
                # 等迟到答复的补 ACK / 重发刷新处理完（墙钟等待，虚拟时钟不动）
                await self._wait_for(
                    lambda: self._count_acks() >= acks_before + len(queued))
                if self.call is not None and not self.call.ended:
                    await self._flush_retry(self.call)
                else:
                    for c in self.ended_calls.values():
                        await self._flush_retry(c)
            return self.snapshot()

    async def resend_last_answer(self) -> dict:
        async with self._lock:
            call: Optional[Call] = None
            if self._last_answer_call_id:
                if self.call and self.call.call_id == self._last_answer_call_id:
                    call = self.call
                else:
                    call = self.ended_calls.get(self._last_answer_call_id)
            pkt = call.last_peer_answer if call else None
            if not pkt:
                raise RuntimeError("暂无可重发的对端刷新答复")
            tag = "重复答复" if not call.ended else "迟到的重复答复（旧通话已结束）"
            self._log("engine", "EVENT",
                      f"手动重发对端最近一次刷新 200 OK（{tag}）",
                      pkt.decode(), call.call_id)
            acks_before = self._count_acks()
            self._send("peer", pkt)
            await self._wait_for(lambda: self._count_acks() > acks_before)
            return self.snapshot()

    async def reset(self) -> dict:
        async with self._lock:
            self.call = None
            self.ended_calls.clear()
            self._last_answer_call_id = None
            self.ext_state = "idle"
            self.parked.clear()
            self.hold_peer_answers = False
            self.reject_media_offer = False
            self.reject_next_media_offer = False
            self.clock = 0.0
            self.logs.clear()
            self._peer_dialogs.clear()
            self._peer_direction.clear()
            self._log("engine", "EVENT", "演练状态已重置（不发信令）", "")
            return self.snapshot()

    # ---------- 虚拟时钟一拍 ----------
    async def _tick(self):
        call = self.call
        if call is not None and not call.ended:
            # 1) 到期判定优先：t == deadline 即到期，此刻到的答复也救不回来
            if self.clock >= call.deadline - 1e-9:
                await self._expire(call)
                return
            # 2) 每轮过半发 re-INVITE（每个刷新点只发一次）；
            #    同一对话若已有未定 INVITE，不再叠加第二笔
            due_at = call.last_refresh_at + REFRESH_INTERVAL
            if self.clock >= due_at - 1e-9 and \
                    all(r.sent_at != due_at for r in call.refreshes.values()) \
                    and call.outstanding_cseq is None:
                await self._send_refresh(call, due_at)
            # 3) 488 拒绝后待补发的刷新：同一对话只等一笔 INVITE，空出来就补
            if call.pending_retry_at is not None and \
                    call.outstanding_cseq is None:
                await self._flush_retry(call)
        await self._drain()

    def _direction_for_refresh(self, call: Call,
                               forced: Optional[str] = None) -> tuple[str, bool]:
        """返回（SDP 方向, 是否携带媒体变更）。"""
        if forced is not None:
            return forced, False
        if call.media_pending is not None:
            if call.media_pending == call.media_confirmed:
                # 待确认方向与在用方向相同 = 请求方已撤销变更，无需再协商
                call.media_pending = None
                call.media_pending_since = None
                return call.media_confirmed, False
            return call.media_pending, True
        return call.media_confirmed, False

    async def _send_refresh(self, call: Call, due_at: float,
                            forced_direction: Optional[str] = None,
                            retry: bool = False):
        # CSeq 只递增一点（靠 next_cseq 保证不复用），
        # 因为补发的刷新与媒体协商会各占一笔 INVITE
        cseq = max(call.last_cseq + 1, call.next_cseq)
        call.next_cseq = cseq + 2  # INVITE 一律用奇数序号，留给同轮补发
        call.last_cseq = cseq
        direction, media = self._direction_for_refresh(call, forced_direction)
        refresh = Refresh(cseq=cseq, sent_at=due_at,
                          direction=direction, media=media, retry=retry)
        call.refreshes[cseq] = refresh
        call.outstanding_cseq = cseq
        parked_before = len(self.parked)
        tag = call.call_id  # 仅用于 SDP owner 唯一性
        reinvite = sip.build_request(
            "INVITE", call.peer_uri,
            via_host=self.host, via_port=self.ext_port,
            from_uri=self.ext_uri, to_uri=self.peer_uri,
            call_id=call.call_id, cseq=cseq,
            from_tag=self._ext_tag(call), to_tag="peer-tag",
            contact=self.ext_uri, session_expires=SESSION_EXPIRES,
            sdp_owner=tag, sdp_direction=direction,
        )
        kind = "re-INVITE 刷新会话"
        if retry:
            kind = "re-INVITE 补发刷新（488 拒绝媒体变更后，不改方向）"
        if media:
            kind = (f"re-INVITE 刷新会话 + 媒体协商（{direction}）"
                    if direction != TALK_DIRECTION
                    else "re-INVITE 刷新会话 + 媒体协商（sendrecv 恢复）")
            call.media_offer_cseq = cseq
        self._log("ext->peer", "SIP",
                  f"{kind}（CSeq {cseq}，虚拟 t={self.clock:.0f}s）",
                  reinvite.decode(), call.call_id)
        self._send("ext", reinvite)
        if not self.hold_peer_answers:
            # 等对端最终答复在同一虚拟时刻处理完（墙钟等待，不推进时钟）
            await self._wait_for(
                lambda: refresh.answered or refresh.rejected)
            if refresh.rejected:
                await self._flush_retry(call)
        else:
            await self._wait_for(
                lambda: len(self.parked) > parked_before or refresh.rejected)
            if refresh.rejected:
                await self._flush_retry(call)
            await self._drain()

    def _ext_tag(self, call: Call) -> str:
        return call.ext_tag

    async def _expire(self, call: Call):
        call.ended = True
        call.end_reason = "session-expired"
        # 通话已结束：不再有在途协商，待确认方向随之作废（已确认方向留作记录）
        call.media_pending = None
        call.media_offer_cseq = None
        call.pending_retry_at = None
        call.outstanding_cseq = None
        cseq = call.last_cseq + 1
        call.last_cseq = cseq
        bye = sip.build_request(
            "BYE", call.peer_uri,
            via_host=self.host, via_port=self.ext_port,
            from_uri=self.ext_uri, to_uri=self.peer_uri,
            call_id=call.call_id, cseq=cseq,
            from_tag=self._ext_tag(call), to_tag="peer-tag",
            contact=self.ext_uri,
        )
        self._log("ext->peer", "SIP",
                  f"会话到期（90s 未获有效刷新），发 BYE 并释放分机，"
                  f"可立即开新通话（虚拟 t={self.clock:.0f}s）",
                  bye.decode(), call.call_id)
        self._send("ext", bye)
        # 分机立即腾出来接下一通
        self.ext_state = "idle"
        self.ended_calls[call.call_id] = call
        # 等对端 BYE 的 200 OK 落账（不影响分机已释放的事实）
        await self._wait_for(
            lambda: any("BYE" in e.summary and e.raw.startswith("SIP/2.0")
                        for e in self.logs))
        await self._drain()

    # ---------- UDP 收包分发 ----------
    def _on_receive(self, socket_name: str, data: bytes, addr):
        msg = parse_message(data)
        if socket_name == "ext":
            # 分机收到对端发来的消息
            self._handle_at_ext(msg, data)
        else:
            # 对端收到分机发来的消息
            self._handle_at_peer(msg, data)

    # ---------- 对端（peer）行为 ----------
    def _handle_at_peer(self, msg: SipMessage, raw: bytes):
        if msg.is_request and msg.method == "INVITE":
            self._peer_dialogs[msg.call_id] = msg
            se = msg.session_expires or SESSION_EXPIRES
            offered = parse_sdp_direction(msg.body)
            if msg.cseq == 1:
                self._peer_direction[msg.call_id] = offered
                answer = sip.build_response(
                    msg, status=200, reason="OK",
                    contact=self.peer_uri, session_expires=se,
                    sdp_owner="peer", sdp_host=self.host,
                    sdp_direction=offered,
                )
                # 初始 INVITE 立即应答，不受暂扣/拒协商开关影响
                self._log("peer->ext", "SIP",
                          f"200 OK（初始呼叫应答，媒体 {offered}）",
                          answer.decode(), msg.call_id)
                self._send("peer", answer)
                return

            current = self._peer_direction.get(msg.call_id, TALK_DIRECTION)
            is_media_change = offered != current
            reject = is_media_change and (
                self.reject_media_offer or self.reject_next_media_offer)
            if reject:
                if self.reject_next_media_offer:
                    self.reject_next_media_offer = False
                answer = sip.build_response(
                    msg, status=488, reason="Not Acceptable Here",
                    contact=self.peer_uri,
                )
                self._log("peer->peer", "EVENT",
                          f"收到媒体变更 re-INVITE（CSeq {msg.cseq}，"
                          f"{current} → {offered}）：对端以 488 拒绝，"
                          f"原方向保留", answer.decode(), msg.call_id)
                self._log("peer->ext", "SIP",
                          f"488 Not Acceptable Here（拒绝媒体变更 CSeq "
                          f"{msg.cseq}）", answer.decode(), msg.call_id)
                self._send("peer", answer)
                return

            answer = sip.build_response(
                msg, status=200, reason="OK",
                contact=self.peer_uri, session_expires=se,
                sdp_owner="peer", sdp_host=self.host,
                sdp_direction=offered,
            )
            if is_media_change:
                self._peer_direction[msg.call_id] = offered
            kind = ("媒体变更" if is_media_change else "刷新")
            self._log("peer->peer", "EVENT",
                      f"收到 re-INVITE（CSeq {msg.cseq}，{kind} "
                      f"{current} → {offered}），生成 200 OK",
                      answer.decode(), msg.call_id)
            if self.hold_peer_answers:
                self.parked.append(ParkedAnswer(
                    raw=answer, call_id=msg.call_id, cseq=msg.cseq,
                    direction=offered, status=200,
                ))
                self._log("engine", "EVENT",
                          f"成功答复被暂扣（CSeq {msg.cseq}，当前暂扣 "
                          f"{len(self.parked)} 个）", "", msg.call_id)
            else:
                self._log("peer->ext", "SIP",
                          f"200 OK（刷新/媒体应答 CSeq {msg.cseq}，"
                          f"{offered}）", answer.decode(), msg.call_id)
                self._send("peer", answer)
        elif msg.is_request and msg.method == "ACK":
            self._log("peer->peer", "EVENT",
                      f"对端收到 ACK（CSeq {msg.cseq}）", raw.decode(), msg.call_id)
        elif msg.is_request and msg.method == "BYE":
            ok = sip.build_response(
                msg, status=200, reason="OK", contact=self.peer_uri,
            )
            self._log("peer->ext", "SIP", "200 OK（BYE 应答）",
                      ok.decode(), msg.call_id)
            self._send("peer", ok)
        else:
            self._log("peer->peer", "EVENT",
                      f"对端忽略未实现消息：{msg.method or msg.status}",
                      raw.decode(), msg.call_id)

    # ---------- 分机（ext）行为 ----------
    def _handle_at_ext(self, msg: SipMessage, raw: bytes):
        if msg.is_response and msg.cseq_method == "INVITE":
            if msg.status == 200:
                self._handle_invite_200(msg, raw)
            elif msg.status and msg.status >= 300:
                self._handle_invite_failure(msg, raw)
        elif msg.is_response and msg.status == 200 and msg.cseq_method == "BYE":
            self._log("ext->ext", "EVENT",
                      f"分机收到 BYE 的 200 OK（CSeq {msg.cseq}），通话彻底结束",
                      raw.decode(), msg.call_id)
        else:
            self._log("ext->ext", "EVENT",
                      f"分机忽略消息：{msg.status} {msg.cseq_method}",
                      raw.decode(), msg.call_id)

    def _handle_invite_200(self, msg: SipMessage, raw: bytes):
        cseq = msg.cseq
        # 初始 INVITE 的 200 OK：建立通话
        if cseq == 1:
            if self.ext_state != "ringing":
                self._log("ext->ext", "EVENT",
                          "忽略异常的初始 INVITE 答复（分机不在振铃态）",
                          raw.decode(), msg.call_id)
                return
            initial_dir = parse_sdp_direction(msg.body)
            call = Call(
                call_id=msg.call_id,
                peer_uri=self.peer_uri,
                started_at=self.clock,
                deadline=self.clock + SESSION_EXPIRES,
                last_refresh_at=self.clock,
                ext_tag=msg.from_tag,
                last_cseq=1,
                media_confirmed=initial_dir,
            )
            self.call = call
            self.ext_state = "in-call"
            self._log("ext->peer", "SIP",
                      f"ACK（确认初始 200 OK，媒体 {initial_dir}，"
                      "会话开始计时，90s 后到期）",
                      self._ack_bytes(call, cseq).decode(), msg.call_id)
            self._send("ext", self._ack_bytes(call, cseq))
            return

        # re-INVITE 的 200 OK：可能属于当前通话，也可能属于已结束的旧通话
        call = self.call
        if call is not None and call.call_id != msg.call_id:
            # 当前是新通话，这个答复属于已归档的旧通话
            call = self.ended_calls.get(msg.call_id)
        if call is None:
            self._log("ext->ext", "EVENT",
                      f"收到陌生 Call-ID 的 200 OK（{msg.call_id}），忽略",
                      raw.decode(), msg.call_id)
            return

        refresh = call.refreshes.get(cseq)
        if refresh is None:
            self._log("ext->ext", "EVENT",
                      f"收到无对应 re-INVITE 的 200 OK（CSeq {cseq}），忽略",
                      raw.decode(), msg.call_id)
            return

        direction = parse_sdp_direction(msg.body)
        # 无论通话是否结束、是否重复，先按原对话回 ACK；同时留存答复供手动重发
        call.last_peer_answer = raw
        self._last_answer_call_id = call.call_id
        if call.outstanding_cseq == cseq:
            call.outstanding_cseq = None
        ack = self._ack_bytes(call, cseq)
        late = call.ended
        # 已被 488 拒绝过的 CSeq 再来 200 OK 属于协议上不应出现的情况：
        # 只补 ACK，不再当作有效答复
        dup = refresh.answered or refresh.rejected
        self._log(
            "ext->peer", "SIP",
            "ACK（确认刷新 200 OK"
            + ("，迟到答复" if late else "")
            + ("，重复答复" if dup else "")
            + (f"，媒体 {direction}" if refresh.media else "")
            + f"，CSeq {cseq}）",
            ack.decode(), call.call_id,
        )
        self._send("ext", ack)

        if late:
            # 旧通话已结束：只补 ACK，不复活、不影响新通话
            self._log("engine", "EVENT",
                      f"旧刷新答复在通话结束后才到（CSeq {cseq}）："
                      "已按原对话补 ACK，旧通话保持结束，媒体方向不变",
                      "", call.call_id)
            return
        if dup:
            # 重复答复不延长计时
            self._log("engine", "EVENT",
                      f"重复 200 OK（CSeq {cseq}）：不重新计时，期限不变 "
                      f"（t={call.deadline:.0f}s）",
                      "", call.call_id)
            return
        if self.clock >= call.deadline - 1e-9:
            # 到期点及之后才到，按迟到处理，不续命
            self._log("engine", "EVENT",
                      f"200 OK（CSeq {cseq}）到达时已到期，不重新计时",
                      "", call.call_id)
            return

        # 首个、且在到期前到达：从收包时刻重新计时
        refresh.answered = True
        refresh.status = 200
        call.last_refresh_at = self.clock
        call.deadline = self.clock + SESSION_EXPIRES
        if refresh.media and call.media_offer_cseq == cseq:
            self._confirm_media(call, refresh, direction)
        self._log("engine", "EVENT",
                  f"有效刷新（CSeq {cseq}）：从收包时刻重新计时 90s，"
                  f"新期限 t={call.deadline:.0f}s",
                  "", call.call_id)
        # 本轮被拒的媒体提议若还有在途补发，等它落定即可；这里不重复登记

    def _confirm_media(self, call: Call, refresh: Refresh, direction: str):
        """成功答复后切换媒体方向；对端答复的方向才是最终生效方向。"""
        wanted = refresh.direction          # 以这笔 INVITE 实际提议的方向为准
        call.media_offer_cseq = None
        if direction != wanted:
            self._log("engine", "EVENT",
                      f"媒体协商答复方向 {direction} 与提议 {wanted} 不符："
                      f"未切换，已确认方向仍为 {call.media_confirmed}",
                      "", call.call_id)
            return
        call.media_confirmed = direction
        if call.media_pending == direction:
            call.media_pending = None
            call.media_pending_since = None
        self._log("engine", "EVENT",
                  f"媒体协商成功：方向切换为 {direction}（已确认）",
                  "", call.call_id)

    def _handle_invite_failure(self, msg: SipMessage, raw: bytes):
        """408/488 等最终失败答复：不续命、不切方向；被拒的刷新需补一笔。"""
        cseq = msg.cseq
        call = self.call
        if call is None or call.call_id != msg.call_id:
            call = self.ended_calls.get(msg.call_id)
        if call is None:
            self._log("ext->ext", "EVENT",
                      f"收到陌生 Call-ID 的失败答复（{msg.call_id}），忽略",
                      raw.decode(), msg.call_id)
            return
        refresh = call.refreshes.get(cseq)
        if refresh is None:
            self._log("ext->ext", "EVENT",
                      f"收到无对应 re-INVITE 的失败答复（CSeq {cseq} "
                      f"{msg.status}），忽略", raw.decode(), msg.call_id)
            return

        ack = self._ack_bytes(call, cseq)
        if call.outstanding_cseq == cseq:
            call.outstanding_cseq = None
        late = call.ended
        refresh.rejected = True
        refresh.status = msg.status
        self._log("ext->peer", "SIP",
                  f"ACK（确认 {msg.status} 失败答复"
                  + ("，迟到" if late else "")
                  + f"，CSeq {cseq}）", ack.decode(), call.call_id)
        self._send("ext", ack)

        if late:
            self._log("engine", "EVENT",
                      f"旧刷新答复（CSeq {cseq}，{msg.status}）在通话结束后才到："
                      "仅补 ACK，旧通话保持结束，媒体方向不变",
                      "", call.call_id)
            return

        rejected_dir = refresh.direction
        if refresh.media and call.media_offer_cseq == cseq:
            call.media_offer_cseq = None
            # 原方向保留：media_confirmed 不动，待确认方向继续排队
            call.last_media_reject = {
                "cseq": cseq,
                "requested": rejected_dir,
                "status": msg.status,
                "at": self.clock,
            }
            self._log("engine", "EVENT",
                      f"媒体协商被拒（CSeq {cseq}，{msg.status}）："
                      f"保持原方向 {call.media_confirmed}，"
                      f"待确认方向仍为 {call.media_pending}",
                      "", call.call_id)

        # 本轮尚未续期 → 必须仍在本轮期限内补一笔刷新（不改方向，避免再次被拒）。
        # 只对“本轮首次被拒”登记补发；补发本身再被拒就不再连环重试，避免死循环。
        if not refresh.answered and not refresh.retry_sent and not refresh.retry:
            refresh.retry_sent = True
            call.pending_retry_at = refresh.sent_at
            self._log("engine", "EVENT",
                      f"本轮（刷新点 t={refresh.sent_at:.0f}s）尚未续期："
                      f"将立即补发一笔不改方向的刷新 re-INVITE",
                      "", call.call_id)

    async def _flush_retry(self, call: Call):
        """补发因 488 等失败而未完成续期的那一轮刷新（不改方向）。"""
        if call.pending_retry_at is None or call.ended:
            return
        if call.outstanding_cseq is not None:
            return  # 同一对话只等一笔 INVITE 的最终答复
        due_at = call.pending_retry_at
        call.pending_retry_at = None
        await self._send_refresh(
            call, due_at, forced_direction=call.media_confirmed, retry=True)

    def _ack_bytes(self, call: Call, cseq: int) -> bytes:
        return sip.build_request(
            "ACK", call.peer_uri,
            via_host=self.host, via_port=self.ext_port,
            from_uri=self.ext_uri, to_uri=self.peer_uri,
            call_id=call.call_id, cseq=cseq,
            from_tag=self._ext_tag(call), to_tag="peer-tag",
            contact=self.ext_uri,
        )

    # ---------- 状态快照 ----------
    def snapshot(self) -> dict:
        call = None
        if self.call is not None:
            c = self.call
            call = {
                "call_id": c.call_id,
                "state": "ended" if c.ended else "active",
                "end_reason": c.end_reason,
                "started_at": c.started_at,
                "last_refresh_at": c.last_refresh_at,
                "deadline": c.deadline,
                "remaining": max(0.0, c.deadline - self.clock) if not c.ended else 0.0,
                "next_refresh_at": None if c.ended else c.last_refresh_at + REFRESH_INTERVAL,
                "media_confirmed": c.media_confirmed,
                "media_pending": c.media_pending,
                "media_pending_since": c.media_pending_since,
                "media_offer_cseq": c.media_offer_cseq,
                "last_media_reject": c.last_media_reject,
                "outstanding_cseq": c.outstanding_cseq,
                "refreshes": [
                    {
                        "cseq": r.cseq,
                        "sent_at": r.sent_at,
                        "answered": r.answered,
                        "rejected": r.rejected,
                        "status": r.status,
                        "direction": r.direction,
                        "media": r.media,
                        "retry_sent": r.retry_sent,
                        "retry": r.retry,
                    }
                    for r in c.refreshes.values()
                ],
            }
        return {
            "clock": self.clock,
            "session_expires": SESSION_EXPIRES,
            "refresh_interval": REFRESH_INTERVAL,
            "ext_state": self.ext_state,
            "hold_peer_answers": self.hold_peer_answers,
            "reject_media_offer": self.reject_media_offer,
            "reject_next_media_offer": self.reject_next_media_offer,
            "parked_count": len(self.parked),
            "parked": [
                {
                    "call_id": p.call_id,
                    "cseq": p.cseq,
                    "direction": p.direction,
                    "status": p.status,
                }
                for p in self.parked
            ],
            "call": call,
            "ended_calls": [
                {
                    "call_id": c.call_id,
                    "end_reason": c.end_reason,
                    "deadline": c.deadline,
                    "ended_at": c.deadline,
                }
                for c in self.ended_calls.values()
            ],
            "logs": [vars(e) for e in reversed(self.logs)],
        }
