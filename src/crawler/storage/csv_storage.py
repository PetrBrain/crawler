import asyncio
import csv
import io
import json
import logging
from pathlib import Path

import aiofiles

from crawler.storage.base import STANDARD_FIELDS, DataStorage, normalize_record


class CSVStorage(DataStorage):
    def __init__(
        self,
        filepath: str | Path,
        encoding: str = "utf-8",
        delimiter: str = ",",
        fieldnames: list[str] | None = None,
        buffer_size: int = 1,
        max_retries: int = 3,
        retry_delay: float = 0.05,
        log: logging.Logger | None = None,
    ) -> None:
        super().__init__(max_retries=max_retries, retry_delay=retry_delay, log=log)
        if not isinstance(buffer_size, int) or isinstance(buffer_size, bool) or buffer_size < 1:
            raise ValueError("buffer_size must be an integer >= 1")

        self.filepath = Path(filepath)
        self.encoding = encoding
        self.delimiter = delimiter
        self.fieldnames: list[str] | None = list(fieldnames) if fieldnames else None
        self.buffer_size = buffer_size
        self._buffer: list[dict] = []
        self._lock = asyncio.Lock()

    @staticmethod
    def _serialize_row(record: dict, fieldnames: list[str]) -> dict[str, str]:
        row: dict[str, str] = {}
        for key in fieldnames:
            val = record.get(key)
            if val is None:
                row[key] = ""
            elif isinstance(val, (list, dict)):
                row[key] = json.dumps(val, ensure_ascii=False)
            else:
                row[key] = str(val)
        return row

    async def _flush_locked(self) -> None:
        if not self._buffer:
            return
        batch = list(self._buffer)
        if self.fieldnames is None:
            keys = list(STANDARD_FIELDS)
            for item in batch:
                for k in item:
                    if k not in keys:
                        keys.append(k)
            self.fieldnames = keys

        fieldnames = self.fieldnames

        async def _write() -> None:
            self.filepath.parent.mkdir(parents=True, exist_ok=True)
            need_header = not self.filepath.is_file() or self.filepath.stat().st_size == 0
            buf = io.StringIO()
            writer = csv.DictWriter(
                buf,
                fieldnames=fieldnames,
                delimiter=self.delimiter,
                lineterminator="\n",
                extrasaction="ignore",
            )
            if need_header:
                writer.writeheader()
            for item in batch:
                writer.writerow(self._serialize_row(item, fieldnames))
            async with aiofiles.open(self.filepath, mode="a", encoding=self.encoding) as f:
                await f.write(buf.getvalue())

        await self._run_with_retry(_write, label=f"CSV write to {self.filepath}")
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
        reader = csv.DictReader(io.StringIO(raw), delimiter=self.delimiter)
        records: list[dict] = []
        for row in reader:
            parsed_row = dict(row)
            if "links" in parsed_row and parsed_row["links"]:
                try:
                    parsed_row["links"] = json.loads(parsed_row["links"])
                except json.JSONDecodeError:
                    parsed_row["links"] = []
            elif "links" in parsed_row:
                parsed_row["links"] = []

            if "metadata" in parsed_row and parsed_row["metadata"]:
                try:
                    parsed_row["metadata"] = json.loads(parsed_row["metadata"])
                except json.JSONDecodeError:
                    parsed_row["metadata"] = {}
            elif "metadata" in parsed_row:
                parsed_row["metadata"] = {}

            if "status_code" in parsed_row:
                raw_status = parsed_row["status_code"]
                parsed_row["status_code"] = int(raw_status) if raw_status.isdigit() else None

            records.append(parsed_row)
        return records

    async def close(self) -> None:
        await self.flush()
