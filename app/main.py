"""FastAPI 演练服务：网页 + 控制接口 + 双 SIP/UDP 端点。"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .engine import DrillEngine

SIP_HOST = os.getenv("SIP_HOST", "127.0.0.1")
EXT_PORT = int(os.getenv("EXT_PORT", "5060"))
PEER_PORT = int(os.getenv("PEER_PORT", "5061"))

engine = DrillEngine(host=SIP_HOST, ext_port=EXT_PORT, peer_port=PEER_PORT)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await engine.start()
    yield
    engine.stop()


app = FastAPI(title="SIP 会话计时器演练", lifespan=lifespan)


class DialBody(BaseModel):
    target: str = Field(default="", description="可选对端 SIP URI，缺省用内置对端")


class AdvanceBody(BaseModel):
    seconds: float = Field(gt=0, le=100000)


class HoldBody(BaseModel):
    hold: bool


class RejectMediaBody(BaseModel):
    reject: bool
    once: bool = Field(default=False, description="只拒绝下一次媒体变更")


@app.get("/api/state")
async def get_state():
    return engine.snapshot()


@app.post("/api/dial")
async def dial(body: DialBody):
    try:
        return await engine.dial(body.target.strip())
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/advance")
async def advance(body: AdvanceBody):
    return await engine.advance(body.seconds)


@app.post("/api/hold")
async def hold(body: HoldBody):
    return await engine.set_hold(body.hold)


@app.post("/api/media/hold")
async def media_hold():
    try:
        return await engine.request_hold()
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/media/resume")
async def media_resume():
    try:
        return await engine.request_resume()
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/reject-media")
async def reject_media(body: RejectMediaBody):
    return await engine.set_reject_media(body.reject, body.once)


@app.post("/api/release-parked")
async def release_parked():
    return await engine.release_parked()


@app.post("/api/resend")
async def resend():
    try:
        return await engine.resend_last_answer()
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/reset")
async def reset():
    return await engine.reset()


static_dir = Path(__file__).parent / "static"
app.mount("/static", StaticFiles(directory=static_dir), name="static")


@app.get("/")
async def index():
    return FileResponse(static_dir / "index.html")
