import heapq
from urllib.parse import urldefrag


class CrawlerQueue:
    def __init__(self) -> None:
        self._heap: list[tuple[int, int, str]] = []
        self._seq: int = 0
        self._seen_urls: set[str] = set()
        self._depths: dict[str, int] = {}
        self._in_progress: set[str] = set()
        self._processed: set[str] = set()
        self._failed: dict[str, str] = {}

    @staticmethod
    def normalize_url(url: str) -> str:
        if not isinstance(url, str):
            return ""
        stripped = url.strip()
        if not stripped:
            return ""
        clean_url, _ = urldefrag(stripped)
        return clean_url

    def add_url(self, url: str, priority: int = 0, depth: int = 0) -> bool:
        if not isinstance(priority, int) or isinstance(priority, bool):
            raise ValueError("priority must be an integer")
        if not isinstance(depth, int) or isinstance(depth, bool) or depth < 0:
            raise ValueError("depth must be a non-negative integer")

        normalized = self.normalize_url(url)
        if not normalized or normalized in self._seen_urls:
            return False

        self._seen_urls.add(normalized)
        self._depths[normalized] = depth
        heapq.heappush(self._heap, (-priority, self._seq, normalized))
        self._seq += 1
        return True

    async def get_next(self) -> str | None:
        if not self._heap:
            return None
        _, _, url = heapq.heappop(self._heap)
        self._in_progress.add(url)
        return url

    def get_depth(self, url: str) -> int:
        normalized = self.normalize_url(url)
        return self._depths.get(normalized, 0)

    def mark_processed(self, url: str) -> None:
        normalized = self.normalize_url(url)
        if not normalized:
            return
        self._seen_urls.add(normalized)
        self._in_progress.discard(normalized)
        self._failed.pop(normalized, None)
        self._processed.add(normalized)

    def mark_failed(self, url: str, error: str) -> None:
        normalized = self.normalize_url(url)
        if not normalized:
            return
        self._seen_urls.add(normalized)
        self._in_progress.discard(normalized)
        self._processed.discard(normalized)
        self._failed[normalized] = str(error)

    def has_seen(self, url: str) -> bool:
        normalized = self.normalize_url(url)
        return normalized in self._seen_urls

    def is_empty(self) -> bool:
        return not self._heap

    def __len__(self) -> int:
        return len(self._heap)

    def get_stats(self) -> dict[str, int]:
        return {
            "queued": len(self._heap),
            "in_progress": len(self._in_progress),
            "processed": len(self._processed),
            "failed": len(self._failed),
            "total_seen": len(self._seen_urls),
        }
