import asyncio
import logging
from abc import ABC, abstractmethod
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

STANDARD_FIELDS = (
    "url",
    "title",
    "text",
    "links",
    "metadata",
    "crawled_at",
    "status_code",
    "content_type",
)


def normalize_record(data: dict) -> dict:
    raw_crawled_at = data.get("crawled_at")
    if isinstance(raw_crawled_at, datetime):
        crawled_at = raw_crawled_at.isoformat()
    elif isinstance(raw_crawled_at, str) and raw_crawled_at.strip():
        crawled_at = raw_crawled_at.strip()
    else:
        crawled_at = datetime.now(timezone.utc).isoformat()

    raw_status = data.get("status_code")
    status_code = int(raw_status) if isinstance(raw_status, int) and not isinstance(raw_status, bool) else None

    raw_links = data.get("links")
    links = [str(link) for link in raw_links] if isinstance(raw_links, list) else []

    raw_meta = data.get("metadata")
    metadata = dict(raw_meta) if isinstance(raw_meta, dict) else {}

    return {
        "url": str(data.get("url") or ""),
        "title": str(data.get("title") or ""),
        "text": str(data.get("text") or ""),
        "links": links,
        "metadata": metadata,
        "crawled_at": crawled_at,
        "status_code": status_code,
        "content_type": str(data.get("content_type") or ""),
    }


class DataStorage(ABC):
    def __init__(
        self,
        max_retries: int = 3,
        retry_delay: float = 0.05,
        log: logging.Logger | None = None,
    ) -> None:
        if not isinstance(max_retries, int) or isinstance(max_retries, bool) or max_retries < 0:
            raise ValueError("max_retries must be an integer >= 0")
        if not isinstance(retry_delay, (int, float)) or isinstance(retry_delay, bool) or retry_delay < 0:
            raise ValueError("retry_delay must be a non-negative number")

        self.max_retries = max_retries
        self.retry_delay = float(retry_delay)
        self._logger = log or logger
        self.saved_count: int = 0
        self.write_errors: int = 0

    async def _run_with_retry(self, operation, label: str = "storage write"):
        attempt = 0
        while True:
            try:
                return await operation()
            except Exception as error:
                if attempt >= self.max_retries:
                    self.write_errors += 1
                    self._logger.error(
                        "Failed %s after %d attempt(s) (%s: %s)",
                        label,
                        attempt + 1,
                        type(error).__name__,
                        error,
                    )
                    raise
                delay = self.retry_delay * (2 ** attempt)
                self._logger.warning(
                    "Transient %s failure on attempt %d/%d (%s: %s); retrying in %.3fs",
                    label,
                    attempt + 1,
                    self.max_retries + 1,
                    type(error).__name__,
                    error,
                    delay,
                )
                if delay > 0:
                    await asyncio.sleep(delay)
                attempt += 1

    @abstractmethod
    async def save(self, data: dict) -> None:
        pass

    async def save_batch(self, items: list[dict]) -> None:
        for item in items:
            await self.save(item)

    @abstractmethod
    async def read_all(self) -> list[dict]:
        pass

    async def flush(self) -> None:
        pass

    @abstractmethod
    async def close(self) -> None:
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()

    def get_stats(self) -> dict[str, int]:
        return {
            "saved_count": self.saved_count,
            "write_errors": self.write_errors,
        }
