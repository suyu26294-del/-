import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.cache import InMemoryCache
from app.models import Base
from app.services import MessageService, SendMessageRequest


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
async def test_offline_message_and_replay(db):
    cache = InMemoryCache()
    svc = MessageService(cache)

    send = SendMessageRequest(
        message_id="m1", sender_id="u1", recipient_id="u2", session_id="s1", payload="hello"
    )
    resp = await svc.send_message(db, send)
    assert resp["delivered"] is False
    assert cache.get_unread("s1", "u2") == 1

    rows = await svc.pull_offline(db, "u2", "s1")
    assert len(rows) == 1
    assert rows[0].payload == "hello"
    assert cache.get_unread("s1", "u2") == 0


@pytest.mark.asyncio
async def test_idempotent_by_message_id(db):
    cache = InMemoryCache()
    svc = MessageService(cache)
    req = SendMessageRequest(
        message_id="dup-1", sender_id="u1", recipient_id="u2", session_id="s1", payload="first"
    )

    res1 = await svc.send_message(db, req)
    res2 = await svc.send_message(db, req)
    assert res1["status"] == "ok"
    assert res2["status"] == "duplicate"
