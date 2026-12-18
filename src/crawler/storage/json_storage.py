import asyncio
import json
import logging
from pathlib import Path

import aiofiles

from crawler.storage.base import DataStorage, normalize_record


class JSONStorage(DataStorage):
    def __init__(
        self,
        filepath: str | Path,
        lines: bool = False,
        indent: int | None = 2,
        buffer_size: int = 1,
        encoding: str = "utf-8",
        max_retries: int = 3,
        retry_delay: float = 0.05,
        log: logging.Logger | None = None,
    ) -> None:
        super().__init__(max_retries=max_retries, retry_delay=retry_delay, log=log)
        if not isinstance(buffer_size, int) or isinstance(buffer_size, bool) or buffer_size < 1:
            raise ValueError("buffer_size must be an integer >= 1")

        self.filepath = Path(filepath)
        self.lines = bool(lines)
        self.indent = indent
        self.buffer_size = buffer_size
        self.encoding = encoding
        self._buffer: list[dict] = []
        self._lock = asyncio.Lock()

    async def _flush_locked(self) -> None:
        if not self._buffer:
            return
        batch = list(self._buffer)

        async def _write() -> None:
            self.filepath.parent.mkdir(parents=True, exist_ok=True)
            if self.lines:
                payload = "".join(json.dumps(item, ensure_ascii=False) + "\n" for item in batch)
                async with aiofiles.open(self.filepath, mode="a", encoding=self.encoding) as f:
                    await f.write(payload)
            else:
                existing: list[dict] = []
                if self.filepath.is_file():
                    async with aiofiles.open(self.filepath, mode="r", encoding=self.encoding) as f:
                        raw = await f.read()
                    if raw.strip():
                        parsed = json.loads(raw)
                        if isinstance(parsed, list):
                            existing = parsed
                existing.extend(batch)
                serialized = json.dumps(existing, ensure_ascii=False, indent=self.indent)
                async with aiofiles.open(self.filepath, mode="w", encoding=self.encoding) as f:
                    await f.write(serialized)

        await self._run_with_retry(_write, label=f"JSON write to {self.filepath}")
        self._buffer.clear()
        self.saved_count += len(batch)

    async def save(self, data: dict) -> None:
        record = normalize_record(data)
        async with self._lock:
            self._buffer.append(record)
            if len(self._buffer) >= self.buffer_size:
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
        if not self.filepath.is_file():
            return []
        async with aiofiles.open(self.filepath, mode="r", encoding=self.encoding) as f:
            raw = await f.read()
        if not raw.strip():
            return []
        if self.lines:
            return [json.loads(line) for line in raw.splitlines() if line.strip()]
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, list) else []

    async def close(self) -> None:
        await self.flush()
