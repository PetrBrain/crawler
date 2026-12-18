import asyncio
import json
import logging
from pathlib import Path

import aiosqlite

from crawler.storage.base import DataStorage, normalize_record


class SQLiteStorage(DataStorage):
    def __init__(
        self,
        db_path: str | Path,
        batch_size: int = 1,
        max_retries: int = 3,
        retry_delay: float = 0.05,
        log: logging.Logger | None = None,
    ) -> None:
        super().__init__(max_retries=max_retries, retry_delay=retry_delay, log=log)
        if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size < 1:
            raise ValueError("batch_size must be an integer >= 1")

        self.db_path = Path(db_path)
        self.batch_size = batch_size
        self._conn: aiosqlite.Connection | None = None
        self._initialized = False
        self._buffer: list[dict] = []
        self._lock = asyncio.Lock()

    async def init_db(self) -> None:
        if self._initialized and self._conn is not None:
            return
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(str(self.db_path))
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT NOT NULL,
                title TEXT NOT NULL,
                text TEXT NOT NULL,
                links TEXT NOT NULL,
                metadata TEXT NOT NULL,
                crawled_at TEXT NOT NULL,
                status_code INTEGER,
                content_type TEXT NOT NULL
            )
            """
        )
        await self._conn.execute("CREATE INDEX IF NOT EXISTS idx_pages_url ON pages(url)")
        await self._conn.execute("CREATE INDEX IF NOT EXISTS idx_pages_crawled_at ON pages(crawled_at)")
        await self._conn.commit()
        self._initialized = True

    @staticmethod
    def _to_row_tuple(record: dict) -> tuple:
        return (
            record["url"],
            record["title"],
            record["text"],
            json.dumps(record["links"], ensure_ascii=False),
            json.dumps(record["metadata"], ensure_ascii=False),
            record["crawled_at"],
            record["status_code"],
            record["content_type"],
        )

    async def _flush_locked(self) -> None:
        if not self._buffer:
            return
        if not self._initialized or self._conn is None:
            await self.init_db()
        batch = list(self._buffer)
        rows = [self._to_row_tuple(item) for item in batch]

        async def _write() -> None:
            await self._conn.executemany(
                """
                INSERT INTO pages (url, title, text, links, metadata, crawled_at, status_code, content_type)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
            await self._conn.commit()

        await self._run_with_retry(_write, label=f"SQLite write to {self.db_path}")
        self._buffer.clear()
        self.saved_count += len(batch)

    async def save(self, data: dict) -> None:
        record = normalize_record(data)
        async with self._lock:
            self._buffer.append(record)
            if len(self._buffer) >= self.batch_size:
                await self._flush_locked()

    async def save_batch(self, items: list[dict]) -> None:
        if not items:
            return
        records = [normalize_record(item) for item in items]
        async with self._lock:
            self._buffer.extend(records)
            await self._flush_locked()

    async def flush(self) -> None:
        async with self._lock:
            await self._flush_locked()

    async def read_all(self) -> list[dict]:
        await self.flush()
        if not self._initialized or self._conn is None:
            if not self.db_path.is_file():
                return []
            await self.init_db()
        async with self._conn.execute(
            "SELECT url, title, text, links, metadata, crawled_at, status_code, content_type FROM pages ORDER BY id"
        ) as cursor:
            rows = await cursor.fetchall()
        results: list[dict] = []
        for row in rows:
            results.append({
                "url": row["url"],
                "title": row["title"],
                "text": row["text"],
                "links": json.loads(row["links"]),
                "metadata": json.loads(row["metadata"]),
                "crawled_at": row["crawled_at"],
                "status_code": row["status_code"],
                "content_type": row["content_type"],
            })
        return results

    async def get_indexes(self) -> list[str]:
        if not self._initialized or self._conn is None:
            await self.init_db()
        async with self._conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='pages'"
        ) as cursor:
            rows = await cursor.fetchall()
        return [row[0] for row in rows]

    async def close(self) -> None:
        await self.flush()
        if self._conn is not None:
            await self._conn.close()
            self._conn = None
            self._initialized = False
