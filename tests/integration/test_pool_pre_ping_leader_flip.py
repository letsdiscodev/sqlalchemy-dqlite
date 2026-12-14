"""``pool_pre_ping=True`` end-to-end: a leader flip invalidates a pooled slot
and the next checkout reconnects transparently against the live cluster.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.ext.asyncio import create_async_engine

if TYPE_CHECKING:
    from dqlitetestlib import TestClusterControl  # type: ignore[import-not-found]


@pytest.mark.integration
def test_sync_pool_pre_ping_recovers_after_leader_flip(
    engine_url: str,
    cluster_control: TestClusterControl,
) -> None:
    """Without pre-ping the stale slot would surface a leader-change
    OperationalError to the caller; pre-ping absorbs it at checkout."""
    import asyncio

    starting = asyncio.run(cluster_control.current_leader_node())

    engine = create_engine(engine_url, pool_pre_ping=True, pool_size=2, max_overflow=0)
    try:
        # Warm the pool so the next checkout has a slot to pre-ping.
        with engine.connect() as conn:
            assert conn.execute(text("SELECT 1")).scalar() == 1

        flip = asyncio.run(cluster_control.force_leader_flip())
        assert flip.target.node_id != starting.node_id

        with engine.connect() as conn:
            assert conn.execute(text("SELECT 1")).scalar() == 1
    finally:
        engine.dispose()
        asyncio.run(cluster_control.restore_leader(starting))


@pytest.mark.integration
async def test_async_pool_pre_ping_recovers_after_leader_flip(
    async_engine_url: str,
    cluster_control: TestClusterControl,
) -> None:
    """Async sibling of the sync pre-ping test."""
    starting_node = await cluster_control.current_leader_node()

    engine = create_async_engine(async_engine_url, pool_pre_ping=True, pool_size=2, max_overflow=0)
    try:
        async with engine.connect() as conn:
            result = await conn.execute(text("SELECT 1"))
            assert result.scalar() == 1

        flip = await cluster_control.force_leader_flip()
        assert flip.target.node_id != starting_node.node_id

        async with engine.connect() as conn:
            result = await conn.execute(text("SELECT 1"))
            assert result.scalar() == 1
    finally:
        await engine.dispose()
        await cluster_control.restore_leader(starting_node)
