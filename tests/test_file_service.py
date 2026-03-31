import os
import tempfile

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.cache import InMemoryCache
from app.models import Base
from app.services import FileService


@pytest.fixture
async def db():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_maker = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with session_maker() as session:
        yield session
    await engine.dispose()


@pytest.mark.asyncio
async def test_chunk_upload_resume_and_assemble(db):
    cache = InMemoryCache()
    with tempfile.TemporaryDirectory() as tmp:
        svc = FileService(tmp, cache, chunk_size=4)
        await svc.init_upload(db, "f1", "demo.bin", 10)
        await svc.upload_chunk(db, "f1", 0, 0, b"abcd")
        await svc.upload_chunk(db, "f1", 2, 8, b"ij")

        missing = await svc.missing_chunks(db, "f1")
        assert missing == [1]

        await svc.upload_chunk(db, "f1", 1, 4, b"efgh")
        missing = await svc.missing_chunks(db, "f1")
        assert missing == []

        out = os.path.join(tmp, "out.bin")
        await svc.assemble_file(db, "f1", out)
        assert open(out, "rb").read() == b"abcdefghij"


@pytest.mark.asyncio
async def test_hot_chunk_cache(db):
    cache = InMemoryCache()
    with tempfile.TemporaryDirectory() as tmp:
        svc = FileService(tmp, cache, chunk_size=4)
        await svc.init_upload(db, "f2", "cache.bin", 4)
        await svc.upload_chunk(db, "f2", 0, 0, b"1234")

        data1 = await svc.download_chunk(db, "f2", 0)
        data2 = await svc.download_chunk(db, "f2", 0)
        assert data1 == data2 == b"1234"
