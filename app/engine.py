"""演练引擎：值班分机与对端两个本地 SIP/UDP 端点。

要点
----
* 两个真实 UDP socket（分机 ext、对端 peer），互发真实数据报。
* 虚拟时钟由网页推进；只有推进时才检查“过半刷新 / 到期 BYE”。
* Session-Expires 固定 90 秒；每轮过半（45s）分机发 re-INVITE。
* 仅在到期前收到“本轮刷新对应的 200 OK”才从收包时刻重新计时；
  同一 CSeq 的重复答复不延长。
* 到期立即 BYE 并释放分机；旧刷新迟到的 200 OK 仍按原通话回 ACK，
  但旧通话保持结束，新通话期限不受影响。
"""
from __future__ import annotations

import asyncio
import itertools
import time
from dataclasses import dataclass, field
from typing import Optional

from . import sip
from .sip import SESSION_EXPIRES, REFRESH_INTERVAL, SipMessage, parse_message

EXT_USER = "1000"
PEER_USER = "2000"
MAX_LOG = 500


@dataclass
class Refresh:
    cseq: int
    sent_at: float
    answered: bool = False          # 首个对应 200 OK 收到后置 True，重复不再生效


@dataclass
class Call:
    call_id: str
    peer_uri: str
    started_at: float               # 初始 200 OK 到达时刻（虚拟时钟）
    deadline: float                 # 当前到期时刻
    last_refresh_at: float          # 最近一次有效刷新的收包时刻
    ext_tag: str                    # 初始 INVITE 的 From-tag，ACK 须沿用
    last_cseq: int = 0
    refreshes: dict[int, Refresh] = field(default_factory=dict)
    last_peer_answer: Optional[bytes] = None  # 对端最近一次刷新 200 OK，供重发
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
        self.parked: list[bytes] = []         # 被暂扣的对端 200 OK
        self._transports: dict[str, asyncio.DatagramTransport] = {}
        self._lock = asyncio.Lock()
        # 对端侧按 Call-ID 记录对话（to-tag），通话结束后保留以处理迟到答复
        self._peer_dialogs: dict[str, SipMessage] = {}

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
                      f"对端刷新答复已{'暂扣' if hold else '放行（即时答复）'}",
                      "")
            return self.snapshot()

    async def release_parked(self) -> dict:
        async with self._lock:
            if not self.parked:
                self._log("engine", "EVENT", "没有暂扣中的答复", "")
            else:
                self._log("engine", "EVENT",
                          f"放行 {len(self.parked)} 个暂扣的对端 200 OK", "")
                queued = self.parked
                self.parked = []
                acks_before = self._count_acks()
                for pkt in queued:
                    self._send("peer", pkt)
                # 等迟到答复的补 ACK 处理完（墙钟等待，虚拟时钟不动）
                await self._wait_for(
                    lambda: self._count_acks() >= acks_before + len(queued))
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
            self.clock = 0.0
            self.logs.clear()
            self._peer_dialogs.clear()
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
            # 2) 每轮过半发 re-INVITE（每个刷新点只发一次）
            due_at = call.last_refresh_at + REFRESH_INTERVAL
            if self.clock >= due_at - 1e-9 and \
                    all(r.sent_at != due_at for r in call.refreshes.values()):
                await self._send_refresh(call, due_at)
        await self._drain()

    async def _send_refresh(self, call: Call, due_at: float):
        cseq = call.last_cseq + 2  # 1=INVITE，2=ACK，re-INVITE 从 3 开始
        call.last_cseq = cseq
        refresh = Refresh(cseq=cseq, sent_at=due_at)
        call.refreshes[cseq] = refresh
        parked_before = len(self.parked)
        tag = call.call_id  # 仅用于 SDP owner 唯一性
        reinvite = sip.build_request(
            "INVITE", call.peer_uri,
            via_host=self.host, via_port=self.ext_port,
            from_uri=self.ext_uri, to_uri=self.peer_uri,
            call_id=call.call_id, cseq=cseq,
            from_tag=self._ext_tag(call), to_tag="peer-tag",
            contact=self.ext_uri, session_expires=SESSION_EXPIRES,
            sdp_owner=tag,
        )
        self._log("ext->peer", "SIP",
                  f"re-INVITE 刷新会话（CSeq {cseq}，虚拟 t={self.clock:.0f}s）",
                  reinvite.decode(), call.call_id)
        self._send("ext", reinvite)
        if not self.hold_peer_answers:
            # 等对端 200 OK 在同一虚拟时刻处理完（墙钟等待，不推进时钟）
            await self._wait_for(lambda: refresh.answered)
        else:
            await self._wait_for(lambda: len(self.parked) > parked_before)
            await self._drain()

    def _ext_tag(self, call: Call) -> str:
        return call.ext_tag

    async def _expire(self, call: Call):
        call.ended = True
        call.end_reason = "session-expired"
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
            answer = sip.build_response(
                msg, status=200, reason="OK",
                contact=self.peer_uri, session_expires=se,
                sdp_owner="peer", sdp_host=self.host,
            )
            if msg.cseq == 1:
                # 初始 INVITE 立即应答，不受暂扣开关影响
                self._log("peer->ext", "SIP",
                          "200 OK（初始呼叫应答）", answer.decode(), msg.call_id)
                self._send("peer", answer)
            else:
                self._log("peer->peer", "EVENT",
                          f"收到 re-INVITE（CSeq {msg.cseq}），生成 200 OK",
                          answer.decode(), msg.call_id)
                if self.hold_peer_answers:
                    self.parked.append(answer)
                    self._log("engine", "EVENT",
                              f"刷新答复被暂扣（CSeq {msg.cseq}，当前暂扣 "
                              f"{len(self.parked)} 个）", "", msg.call_id)
                else:
                    self._log("peer->ext", "SIP",
                              f"200 OK（刷新应答 CSeq {msg.cseq}）",
                              answer.decode(), msg.call_id)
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
        if msg.is_response and msg.status == 200 and msg.cseq_method == "INVITE":
            self._handle_invite_200(msg, raw)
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
            call = Call(
                call_id=msg.call_id,
                peer_uri=self.peer_uri,
                started_at=self.clock,
                deadline=self.clock + SESSION_EXPIRES,
                last_refresh_at=self.clock,
                ext_tag=msg.from_tag,
                last_cseq=1,
            )
            self.call = call
            self.ext_state = "in-call"
            self._log("ext->peer", "SIP",
                      "ACK（确认初始 200 OK，会话开始计时，90s 后到期）",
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

        # 无论通话是否结束、是否重复，先按原通话回 ACK；同时留存答复供手动重发
        call.last_peer_answer = raw
        self._last_answer_call_id = call.call_id
        ack = self._ack_bytes(call, cseq)
        late = call.ended
        dup = refresh.answered
        self._log(
            "ext->peer", "SIP",
            "ACK（确认刷新 200 OK"
            + ("，迟到答复" if late else "")
            + ("，重复答复" if dup else "")
            + f"，CSeq {cseq}）",
            ack.decode(), call.call_id,
        )
        self._send("ext", ack)

        if late:
            # 旧通话已结束：只补 ACK，不复活、不影响新通话
            self._log("engine", "EVENT",
                      "旧刷新答复在通话结束后才到：已补 ACK，旧通话保持结束",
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
        call.last_refresh_at = self.clock
        call.deadline = self.clock + SESSION_EXPIRES
        self._log("engine", "EVENT",
                  f"有效刷新（CSeq {cseq}）：从收包时刻重新计时 90s，"
                  f"新期限 t={call.deadline:.0f}s",
                  "", call.call_id)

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
                "refreshes": [
                    {
                        "cseq": r.cseq,
                        "sent_at": r.sent_at,
                        "answered": r.answered,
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
            "parked_count": len(self.parked),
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
