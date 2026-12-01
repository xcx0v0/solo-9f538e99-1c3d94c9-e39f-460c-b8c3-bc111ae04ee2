"""极简 SIP 文本信令的构造与解析。

只实现演练所需的 INVITE / ACK / BYE / 200 OK，
消息均为 UTF-8 文本，走真实 UDP 数据报。
"""
from __future__ import annotations

from dataclasses import dataclass, field

CRLF = "\r\n"

# 演练固定的会话刷新周期（秒）
SESSION_EXPIRES = 90
REFRESH_INTERVAL = SESSION_EXPIRES // 2  # 每轮过半即 45 秒

SDP_TEMPLATE = (
    "v=0\r\n"
    "o=- {tag} 1 IN IP4 {host}\r\n"
    "s=SIP Drill\r\n"
    "c=IN IP4 {host}\r\n"
    "t=0 0\r\n"
    "m=audio 8000 RTP/AVP 0\r\n"
    "a=rtpmap:0 PCMU/8000\r\n"
    "a={direction}\r\n"
)

# 演练只用两种媒体方向：正常双向、保持（inactive）
DIRECTIONS = ("sendrecv", "sendonly", "recvonly", "inactive")


def parse_sdp_direction(body: str) -> str:
    """从 SDP 正文取方向属性；缺省按 sendrecv 处理。"""
    for line in body.replace("\r\n", "\n").split("\n"):
        line = line.strip()
        if line.startswith("a=") and line[2:] in DIRECTIONS:
            return line[2:]
    return "sendrecv"


@dataclass
class SipMessage:
    """一条 SIP 消息（请求或响应）。"""

    method: str | None = None          # 请求方法；响应为 None
    ruri: str | None = None            # 请求行 Request-URI
    status: int | None = None          # 响应状态码
    reason: str | None = None
    headers: dict[str, str] = field(default_factory=dict)
    body: str = ""
    raw: str = ""

    # ---- 常用头的便捷访问 ----
    @property
    def call_id(self) -> str:
        return self.headers.get("Call-ID", "")

    @property
    def cseq(self) -> int:
        raw = self.headers.get("CSeq", "0")
        return int(raw.split()[0]) if raw else 0

    @property
    def cseq_method(self) -> str:
        raw = self.headers.get("CSeq", "")
        parts = raw.split()
        return parts[1] if len(parts) > 1 else ""

    @property
    def from_tag(self) -> str:
        return _tag_of(self.headers.get("From", ""))

    @property
    def to_tag(self) -> str:
        return _tag_of(self.headers.get("To", ""))

    @property
    def session_expires(self) -> int | None:
        raw = self.headers.get("Session-Expires")
        if not raw:
            return None
        try:
            return int(raw.split(";")[0].strip())
        except ValueError:
            return None

    @property
    def is_request(self) -> bool:
        return self.method is not None

    @property
    def is_response(self) -> bool:
        return self.status is not None


def _tag_of(addr: str) -> str:
    for part in addr.split(";"):
        part = part.strip()
        if part.lower().startswith("tag="):
            return part[4:]
    return ""


def parse_message(data: bytes) -> SipMessage:
    """按宽松规则解析 UDP 收到的 SIP 文本。"""
    text = data.decode("utf-8", errors="replace")
    raw = text
    if "\r\n\r\n" in text:
        head, body = text.split("\r\n\r\n", 1)
    elif "\n\n" in text:
        head, body = text.split("\n\n", 1)
    else:
        head, body = text, ""
    lines = head.replace("\r\n", "\n").split("\n")
    start = lines[0]
    msg = SipMessage(body=body.rstrip("\r\n"), raw=raw)
    if start.startswith("SIP/2.0"):
        parts = start.split(" ", 2)
        msg.status = int(parts[1])
        msg.reason = parts[2] if len(parts) > 2 else ""
    else:
        req, _via, _sip = start.split(" ")
        msg.method, msg.ruri = req, _via
    for line in lines[1:]:
        if not line or ":" not in line:
            continue
        name, value = line.split(":", 1)
        msg.headers[name.strip()] = value.strip()
    return msg


def _serialize(start_line: str, headers: dict[str, str], body: str = "") -> bytes:
    # 按 RFC 常见顺序给出 Via/From/To/Call-ID/CSeq，其余头随后
    order = [
        "Via", "From", "To", "Call-ID", "CSeq",
        "Contact", "Max-Forwards", "Content-Type",
        "Session-Expires", "Min-SE", "Allow",
    ]
    lines = [start_line]
    emitted: set[str] = set()
    for name in order:
        if name in headers:
            lines.append(f"{name}: {headers[name]}")
            emitted.add(name)
    for name, value in headers.items():
        if name not in emitted:
            lines.append(f"{name}: {value}")
    head = CRLF.join(lines)
    if body:
        head += CRLF + f"Content-Length: {len(body.encode())}"
        return (head + CRLF + CRLF + body).encode()
    head += CRLF + "Content-Length: 0" + CRLF + CRLF
    return head.encode()


def build_request(
    method: str,
    ruri: str,
    *,
    via_host: str,
    via_port: int,
    from_uri: str,
    to_uri: str,
    call_id: str,
    cseq: int,
    from_tag: str,
    to_tag: str = "",
    contact: str = "",
    session_expires: int | None = None,
    sdp_owner: str = "",
    sdp_direction: str = "sendrecv",
) -> bytes:
    to_header = to_uri + (f";tag={to_tag}" if to_tag else "")
    headers = {
        "Via": (
            f"SIP/2.0/UDP {via_host}:{via_port};branch=z9hG4bK-drill-{call_id}-{cseq}-{method}"
        ),
        "From": f"{from_uri};tag={from_tag}",
        "To": to_header,
        "Call-ID": call_id,
        "CSeq": f"{cseq} {method}",
        "Max-Forwards": "70",
    }
    if contact:
        headers["Contact"] = contact
    body = ""
    if method == "INVITE":
        headers["Session-Expires"] = f"{session_expires};refresher=uac"
        headers["Min-SE"] = "90"
        headers["Content-Type"] = "application/sdp"
        headers["Allow"] = "INVITE, ACK, BYE, CANCEL, OPTIONS"
        body = SDP_TEMPLATE.format(
            tag=sdp_owner or from_tag, host=via_host, direction=sdp_direction)
    return _serialize(f"{method} {ruri} SIP/2.0", headers, body)


def build_response(
    req: SipMessage,
    *,
    status: int,
    reason: str,
    contact: str = "",
    session_expires: int | None = None,
    sdp_owner: str = "",
    sdp_host: str = "",
    sdp_direction: str = "sendrecv",
    include_to_tag: bool = True,
) -> bytes:
    to_header = req.headers.get("To", "")
    if include_to_tag and "tag=" not in to_header.lower():
        to_header = to_header + ";tag=peer-tag"
    headers = {
        "Via": req.headers.get("Via", ""),
        "From": req.headers.get("From", ""),
        "To": to_header,
        "Call-ID": req.call_id,
        "CSeq": req.headers.get("CSeq", ""),
    }
    if contact:
        headers["Contact"] = contact
    body = ""
    if req.method == "INVITE" and status == 200:
        if session_expires is not None:
            headers["Session-Expires"] = f"{session_expires};refresher=uac"
        headers["Content-Type"] = "application/sdp"
        body = SDP_TEMPLATE.format(
            tag=sdp_owner or "peer", host=sdp_host or "127.0.0.1",
            direction=sdp_direction)
    return _serialize(f"SIP/2.0 {status} {reason}", headers, body)
