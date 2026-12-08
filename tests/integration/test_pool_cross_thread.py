"""A pooled sync connection is used by whichever thread checks it out."""

from __future__ import annotations

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import Engine, create_engine, text


def _select_one(engine: Engine) -> int:
    with engine.connect() as conn:
        value: int = conn.execute(text("SELECT 1")).scalar_one()
    return value


def _in_new_thread(engine: Engine) -> int:
    with ThreadPoolExecutor(max_workers=1) as executor:
        return executor.submit(_select_one, engine).result()


@pytest.mark.integration
class TestPoolCrossThread:
    @pytest.mark.parametrize("pool_pre_ping", [False, True])
    def test_single_pooled_connection_serves_other_threads(
        self, engine_url: str, pool_pre_ping: bool
    ) -> None:
        engine = create_engine(engine_url, pool_size=1, max_overflow=0, pool_pre_ping=pool_pre_ping)
        try:
            assert _select_one(engine) == 1
            assert _in_new_thread(engine) == 1
            assert asyncio.run(asyncio.to_thread(_select_one, engine)) == 1
            assert engine.pool.checkedout() == 0  # type: ignore[attr-defined]
        finally:
            disposer = threading.Thread(target=engine.dispose)
            disposer.start()
            disposer.join()

    def test_reset_on_return_runs_on_the_returning_thread(self, engine_url: str) -> None:
        engine = create_engine(engine_url, pool_size=1, max_overflow=0)
        try:
            with engine.begin() as conn:
                conn.execute(text("DROP TABLE IF EXISTS pool_cross_thread"))
                conn.execute(text("CREATE TABLE pool_cross_thread (id INTEGER PRIMARY KEY)"))

            def insert_without_commit() -> None:
                with engine.connect() as conn:
                    conn.execute(text("INSERT INTO pool_cross_thread (id) VALUES (1)"))

            with ThreadPoolExecutor(max_workers=1) as executor:
                executor.submit(insert_without_commit).result()

            with engine.connect() as conn:
                assert conn.execute(text("SELECT id FROM pool_cross_thread")).all() == []
        finally:
            engine.dispose()

    def test_threads_share_a_small_pool(self, engine_url: str) -> None:
        engine = create_engine(engine_url, pool_size=2, max_overflow=0)
        try:
            with ThreadPoolExecutor(max_workers=8) as executor:
                results = list(executor.map(lambda _: _select_one(engine), range(80)))
            assert results == [1] * 80
            assert engine.pool.checkedout() == 0  # type: ignore[attr-defined]
        finally:
            engine.dispose()
