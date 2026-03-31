from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.cache import InMemoryCache
from app.models import ChunkMeta, FileMeta, Message
from app.monitoring import cache_hit_ratio, msg_total, observe_latency, queue_depth


@dataclass
class SendMessageRequest:
    message_id: str
    sender_id: str
    recipient_id: str
    session_id: str
    payload: str
    group_id: str | None = None


class MessageService:
    def __init__(self, cache: InMemoryCache):
        self.cache = cache

    async def send_message(self, db: AsyncSession, req: SendMessageRequest) -> dict:
        with observe_latency():
            message = Message(
                message_id=req.message_id,
                sender_id=req.sender_id,
                recipient_id=req.recipient_id,
                session_id=req.session_id,
                payload=req.payload,
                group_id=req.group_id,
            )
            db.add(message)
            try:
                await db.commit()
            except IntegrityError:
                await db.rollback()
                msg_total.labels(type="chat", status="idempotent_drop").inc()
                return {"status": "duplicate", "delivered": False}

            online = self.cache.is_online(req.recipient_id)
            if not online:
                self.cache.incr_unread(req.session_id, req.recipient_id)
                queue_depth.set(sum(self.cache.unread.values()))
            msg_total.labels(type="chat", status="ok").inc()
            return {"status": "ok", "delivered": online}

    async def ack(self, db: AsyncSession, message_id: str) -> bool:
        query = select(Message).where(Message.message_id == message_id)
        row = (await db.execute(query)).scalar_one_or_none()
        if row is None:
            return False
        row.acked = True
        await db.commit()
        return True

    async def pull_offline(self, db: AsyncSession, recipient_id: str, session_id: str) -> list[Message]:
        query = (
            select(Message)
            .where(Message.recipient_id == recipient_id)
            .where(Message.session_id == session_id)
            .where(Message.acked.is_(False))
            .order_by(Message.id.asc())
        )
        rows = (await db.execute(query)).scalars().all()
        self.cache.reset_unread(session_id, recipient_id)
        queue_depth.set(sum(self.cache.unread.values()))
        return rows


class FileService:
    def __init__(self, chunk_root: str, cache: InMemoryCache, chunk_size: int = 1024 * 1024):
        self.chunk_root = Path(chunk_root)
        self.chunk_root.mkdir(parents=True, exist_ok=True)
        self.cache = cache
        self.chunk_size = chunk_size

    def _chunk_path(self, file_id: str, chunk_id: int) -> Path:
        return self.chunk_root / file_id / f"{chunk_id}.bin"

    async def init_upload(self, db: AsyncSession, file_id: str, file_name: str, size: int) -> dict:
        total_chunks = (size + self.chunk_size - 1) // self.chunk_size
        db.add(FileMeta(file_id=file_id, file_name=file_name, size=size, total_chunks=total_chunks))
        await db.commit()
        return {"file_id": file_id, "total_chunks": total_chunks}

    async def upload_chunk(self, db: AsyncSession, file_id: str, chunk_id: int, offset: int, data: bytes) -> dict:
        checksum = hashlib.sha256(data).hexdigest()
        file_path = self._chunk_path(file_id, chunk_id)
        file_path.parent.mkdir(parents=True, exist_ok=True)
        file_path.write_bytes(data)
        db.add(ChunkMeta(file_id=file_id, chunk_id=chunk_id, offset=offset, checksum=checksum, size=len(data)))
        try:
            await db.commit()
        except IntegrityError:
            await db.rollback()
            return {"status": "duplicate", "checksum": checksum}
        self.cache.cache_chunk(f"{file_id}:{chunk_id}", data)
        return {"status": "ok", "checksum": checksum}

    async def missing_chunks(self, db: AsyncSession, file_id: str) -> list[int]:
        meta = (await db.execute(select(FileMeta).where(FileMeta.file_id == file_id))).scalar_one_or_none()
        if meta is None:
            return []
        uploaded = {
            row.chunk_id
            for row in (await db.execute(select(ChunkMeta).where(ChunkMeta.file_id == file_id))).scalars().all()
        }
        return [i for i in range(meta.total_chunks) if i not in uploaded]

    async def download_chunk(self, db: AsyncSession, file_id: str, chunk_id: int) -> bytes:
        key = f"{file_id}:{chunk_id}"
        hot = self.cache.get_chunk(key)
        if hot is not None:
            cache_hit_ratio.labels(result="hit").inc()
            return hot
        cache_hit_ratio.labels(result="miss").inc()
        row = (await db.execute(
            select(ChunkMeta).where(ChunkMeta.file_id == file_id).where(ChunkMeta.chunk_id == chunk_id)
        )).scalar_one_or_none()
        if row is None:
            raise FileNotFoundError(f"chunk {chunk_id} not found")
        path = self._chunk_path(file_id, chunk_id)
        data = path.read_bytes()
        self.cache.cache_chunk(key, data)
        return data

    async def assemble_file(self, db: AsyncSession, file_id: str, output_path: str) -> str:
        rows = (await db.execute(
            select(ChunkMeta).where(ChunkMeta.file_id == file_id).order_by(ChunkMeta.chunk_id.asc())
        )).scalars().all()
        with open(output_path, "wb") as out:
            for row in rows:
                out.write((self._chunk_path(file_id, row.chunk_id)).read_bytes())
        return output_path
