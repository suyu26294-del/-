from __future__ import annotations

import os
import uuid
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI, HTTPException
from fastapi.responses import Response
from pydantic import BaseModel
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.cache import InMemoryCache
from app.models import Base
from app.monitoring import active_connections
from app.services import FileService, MessageService, SendMessageRequest

DB_URL = os.getenv("DB_URL", "sqlite+aiosqlite:///./dmrfs.db")
CHUNK_ROOT = os.getenv("CHUNK_ROOT", "./data/chunks")

engine = create_async_engine(DB_URL, echo=False)
SessionLocal = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
cache = InMemoryCache()
message_service = MessageService(cache)
file_service = FileService(CHUNK_ROOT, cache)
logger = structlog.get_logger()


@asynccontextmanager
async def lifespan(_: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    logger.info("service_started")
    yield


app = FastAPI(title="Distributed Message Routing & File Service", lifespan=lifespan)


class SendReq(BaseModel):
    message_id: str | None = None
    sender_id: str
    recipient_id: str
    session_id: str
    payload: str
    group_id: str | None = None


class AckReq(BaseModel):
    message_id: str


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/users/{user_id}/online")
async def set_online(user_id: str):
    cache.set_online(user_id, True)
    active_connections.set(len(cache.online_users))
    return {"user_id": user_id, "online": True}


@app.post("/users/{user_id}/offline")
async def set_offline(user_id: str):
    cache.set_online(user_id, False)
    active_connections.set(len(cache.online_users))
    return {"user_id": user_id, "online": False}


@app.post("/messages/send")
async def send_message(req: SendReq):
    req_id = req.message_id or str(uuid.uuid4())
    async with SessionLocal() as db:
        res = await message_service.send_message(
            db,
            SendMessageRequest(
                message_id=req_id,
                sender_id=req.sender_id,
                recipient_id=req.recipient_id,
                session_id=req.session_id,
                payload=req.payload,
                group_id=req.group_id,
            ),
        )
        return {"message_id": req_id, **res}


@app.post("/messages/ack")
async def ack(req: AckReq):
    async with SessionLocal() as db:
        ok = await message_service.ack(db, req.message_id)
        if not ok:
            raise HTTPException(status_code=404, detail="message not found")
    return {"status": "acked"}


@app.get("/messages/offline/{recipient_id}/{session_id}")
async def pull_offline(recipient_id: str, session_id: str):
    async with SessionLocal() as db:
        rows = await message_service.pull_offline(db, recipient_id, session_id)
        return {
            "count": len(rows),
            "messages": [
                {"message_id": r.message_id, "payload": r.payload, "sender_id": r.sender_id}
                for r in rows
            ],
        }


class InitUploadReq(BaseModel):
    file_id: str
    file_name: str
    size: int


class UploadChunkReq(BaseModel):
    file_id: str
    chunk_id: int
    offset: int
    data_hex: str


@app.post("/files/init")
async def init_upload(req: InitUploadReq):
    async with SessionLocal() as db:
        return await file_service.init_upload(db, req.file_id, req.file_name, req.size)


@app.post("/files/chunk")
async def upload_chunk(req: UploadChunkReq):
    data = bytes.fromhex(req.data_hex)
    async with SessionLocal() as db:
        return await file_service.upload_chunk(db, req.file_id, req.chunk_id, req.offset, data)


@app.get("/files/missing/{file_id}")
async def missing(file_id: str):
    async with SessionLocal() as db:
        result = await file_service.missing_chunks(db, file_id)
        return {"file_id": file_id, "missing": result}


@app.get("/files/chunk/{file_id}/{chunk_id}")
async def download_chunk(file_id: str, chunk_id: int):
    async with SessionLocal() as db:
        try:
            data = await file_service.download_chunk(db, file_id, chunk_id)
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
    return {"file_id": file_id, "chunk_id": chunk_id, "data_hex": data.hex()}
