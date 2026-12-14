"""An error raised while the caller handles an unrelated connection failure does not
invalidate the healthy connection it was raised on."""

from __future__ import annotations

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

import dqliteclient.exceptions as client_exc

_TABLE = "disconnect_ignores_handled"


@pytest.mark.integration
def test_sync_constraint_error_inside_a_disconnect_handler(engine_url: str) -> None:
    engine = create_engine(engine_url)
    try:
        with engine.begin() as conn:
            conn.execute(text(f"DROP TABLE IF EXISTS {_TABLE}"))
            conn.execute(text(f"CREATE TABLE {_TABLE} (id INTEGER PRIMARY KEY)"))
            conn.execute(text(f"INSERT INTO {_TABLE} (id) VALUES (1)"))
        with engine.connect() as conn:
            try:
                raise client_exc.DqliteConnectionError("some other connection died")
            except client_exc.DqliteConnectionError:
                with pytest.raises(IntegrityError) as raised:
                    conn.execute(text(f"INSERT INTO {_TABLE} (id) VALUES (1)"))
            assert raised.value.connection_invalidated is False
            conn.rollback()
            assert conn.execute(text("SELECT 1")).scalar_one() == 1
        with engine.begin() as conn:
            conn.execute(text(f"DROP TABLE {_TABLE}"))
    finally:
        engine.dispose()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_async_constraint_error_inside_a_disconnect_handler(async_engine_url: str) -> None:
    table = f"{_TABLE}_aio"
    engine = create_async_engine(async_engine_url)
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f"DROP TABLE IF EXISTS {table}"))
            await conn.execute(text(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY)"))
            await conn.execute(text(f"INSERT INTO {table} (id) VALUES (1)"))
        async with engine.connect() as conn:
            try:
                raise client_exc.DqliteConnectionError("some other connection died")
            except client_exc.DqliteConnectionError:
                with pytest.raises(IntegrityError) as raised:
                    await conn.execute(text(f"INSERT INTO {table} (id) VALUES (1)"))
            assert raised.value.connection_invalidated is False
            await conn.rollback()
            assert (await conn.execute(text("SELECT 1"))).scalar_one() == 1
        async with engine.begin() as conn:
            await conn.execute(text(f"DROP TABLE {table}"))
    finally:
        await engine.dispose()
