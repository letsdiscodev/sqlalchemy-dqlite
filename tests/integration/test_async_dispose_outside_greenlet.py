"""``sync_engine.dispose()`` cannot await a close; it drops the transport and does not
leave the connection open."""

from __future__ import annotations

import logging

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine


@pytest.mark.integration
@pytest.mark.asyncio
async def test_sync_dispose_of_an_async_engine_closes_the_connection(
    async_engine_url: str, caplog: pytest.LogCaptureFixture
) -> None:
    engine = create_async_engine(async_engine_url)
    async with engine.connect() as conn:
        assert (await conn.execute(text("SELECT 1"))).scalar_one() == 1
        raw = await conn.get_raw_connection()
        driver_connection = raw.driver_connection
    assert driver_connection is not None and not driver_connection.closed
    with caplog.at_level(logging.ERROR, logger="sqlalchemy.pool"):
        engine.sync_engine.dispose()
    assert driver_connection.closed
    assert not [r for r in caplog.records if "Exception closing connection" in r.getMessage()]
