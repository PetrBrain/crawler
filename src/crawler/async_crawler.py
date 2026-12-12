import asyncio
import logging
import math

import aiohttp

from crawler.html_parser import HTMLParser

logger = logging.getLogger(__name__)


class AsyncCrawler:
    def __init__(
        self,
        max_concurrent: int = 10,
        connect_timeout: float = 10.0,
        read_timeout: float = 30.0,
        log: logging.Logger | None = None,
        parser: HTMLParser | None = None,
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
        self._logger = log or logger
        self.parser = parser if parser is not None else HTMLParser(log=self._logger)

    def _log_start(self, url: str) -> None:
        self._logger.info("Fetching URL: %s", url)

    def _log_success(self, url: str, status: int, content_length: int) -> None:
        self._logger.info("Fetched URL: %s (status=%d, chars=%d)", url, status, content_length)

    def _log_error(self, url: str, error: Exception) -> None:
        self._logger.error("Failed to fetch URL: %s (%s: %s)", url, type(error).__name__, error)

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            connector = aiohttp.TCPConnector(limit=self.max_concurrent)
            timeout = aiohttp.ClientTimeout(
                sock_connect=self.connect_timeout,
                sock_read=self.read_timeout,
            )
            self._session = aiohttp.ClientSession(connector=connector, timeout=timeout)
        return self._session

    async def __aenter__(self):
        await self._get_session()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()

    async def fetch_url(self, url: str) -> str | None:
        session = await self._get_session()
        async with self._semaphore:
            self._log_start(url)
            try:
                async with session.get(url) as response:
                    response.raise_for_status()
                    text = await response.text()
                    self._log_success(url, response.status, len(text))
                    return text
            except aiohttp.ClientResponseError as error:
                self._log_error(url, error)
                return None
            except asyncio.TimeoutError as error:
                self._log_error(url, error)
                return None
            except aiohttp.ClientError as error:
                self._log_error(url, error)
                return None

    async def fetch_urls(self, urls: list[str]) -> dict[str, str]:
        unique_urls = list(dict.fromkeys(urls))
        if not unique_urls:
            return {}
        contents = await asyncio.gather(*(self.fetch_url(url) for url in unique_urls))
        return {url: content for url, content in zip(unique_urls, contents) if content is not None}

    async def fetch_and_parse(self, url: str, same_domain_only: bool = False) -> dict | None:
        html = await self.fetch_url(url)
        if html is None:
            return None
        return await self.parser.parse_html(html, url, same_domain_only=same_domain_only)

    async def close(self):
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

