import asyncio
import math


class AsyncCrawler:
    def __init__(
        self,
        max_concurrent: int = 10,
        connect_timeout: float = 10.0,
        read_timeout: float = 30.0,
    ):
        if not isinstance(max_concurrent, int) or isinstance(max_concurrent, bool) or max_concurrent < 1:
            raise ValueError("max_concurrent must be an integer >= 1")
        for name, value in (("connect_timeout", connect_timeout), ("read_timeout", read_timeout)):
            if (
                not isinstance(value, (int, float))
                or isinstance(value, bool)
                or not math.isfinite(value)
                or value <= 0
            ):
                raise ValueError(f"{name} must be a positive finite number")

        self.max_concurrent = max_concurrent
        self.connect_timeout = float(connect_timeout)
        self.read_timeout = float(read_timeout)
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._session = None

    async def fetch_url(self, url: str) -> str:
        pass

    async def fetch_urls(self, urls: list[str]) -> dict[str, str]:
        pass

    async def close(self):
        pass

