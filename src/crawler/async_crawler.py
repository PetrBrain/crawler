import asyncio
import logging
import math
import re
import time
from collections.abc import Callable
from urllib.parse import urlparse

import aiohttp

from crawler.crawler_queue import CrawlerQueue
from crawler.html_parser import HTMLParser
from crawler.semaphore_manager import SemaphoreManager

logger = logging.getLogger(__name__)

_VALID_SCHEMES = frozenset({"http", "https"})


class AsyncCrawler:
    def __init__(
        self,
        max_concurrent: int = 10,
        connect_timeout: float = 10.0,
        read_timeout: float = 30.0,
        log: logging.Logger | None = None,
        parser: HTMLParser | None = None,
        max_depth: int = 2,
        max_per_domain: int | None = None,
        include_patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
        queue: CrawlerQueue | None = None,
        semaphore_manager: SemaphoreManager | None = None,
    ):
        if not isinstance(max_concurrent, int) or isinstance(max_concurrent, bool) or max_concurrent < 1:
            raise ValueError("max_concurrent must be an integer >= 1")
        if not isinstance(max_depth, int) or isinstance(max_depth, bool) or max_depth < 0:
            raise ValueError("max_depth must be an integer >= 0")
        for name, value in (("connect_timeout", connect_timeout), ("read_timeout", read_timeout)):
            if (
                not isinstance(value, (int, float))
                or isinstance(value, bool)
                or not math.isfinite(value)
                or value <= 0
            ):
                raise ValueError(f"{name} must be a positive finite number")

        self.max_concurrent = max_concurrent
        self.max_depth = max_depth
        self.connect_timeout = float(connect_timeout)
        self.read_timeout = float(read_timeout)
        self.include_patterns = list(include_patterns) if include_patterns else []
        self.exclude_patterns = list(exclude_patterns) if exclude_patterns else []

        self.semaphore_manager = (
            semaphore_manager
            if semaphore_manager is not None
            else SemaphoreManager(max_concurrent=max_concurrent, max_per_domain=max_per_domain)
        )
        self._semaphore = self.semaphore_manager._global_semaphore
        self._custom_queue = queue
        self.queue = queue if queue is not None else CrawlerQueue()

        self.visited_urls: set[str] = set()
        self.failed_urls: dict[str, str] = {}
        self.processed_urls: dict[str, dict] = {}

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

    async def _fetch_url_with_error(self, url: str) -> tuple[str | None, str | None]:
        session = await self._get_session()
        async with self.semaphore_manager.acquire(url):
            self._log_start(url)
            try:
                async with session.get(url) as response:
                    response.raise_for_status()
                    text = await response.text()
                    self._log_success(url, response.status, len(text))
                    return text, None
            except aiohttp.ClientResponseError as error:
                self._log_error(url, error)
                return None, f"{type(error).__name__}: {error}"
            except asyncio.TimeoutError as error:
                self._log_error(url, error)
                return None, f"{type(error).__name__}: {error}"
            except aiohttp.ClientError as error:
                self._log_error(url, error)
                return None, f"{type(error).__name__}: {error}"

    async def fetch_url(self, url: str) -> str | None:
        text, _ = await self._fetch_url_with_error(url)
        return text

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

    @staticmethod
    def _compile_patterns(patterns: list[str] | None, label: str) -> list[re.Pattern]:
        compiled = []
        for pattern in patterns or []:
            try:
                compiled.append(re.compile(pattern))
            except re.error as error:
                raise ValueError(f"Invalid regex in {label}: {pattern!r} ({error})") from error
        return compiled

    @staticmethod
    def _is_valid_http_url(url: str) -> bool:
        try:
            parsed = urlparse(url)
        except ValueError:
            return False
        return parsed.scheme in _VALID_SCHEMES and bool(parsed.netloc)

    def _should_enqueue(
        self,
        url: str,
        allowed_domains: set[str],
        same_domain_only: bool,
        include_regexes: list[re.Pattern],
        exclude_regexes: list[re.Pattern],
    ) -> bool:
        if not self._is_valid_http_url(url):
            return False
        if same_domain_only and allowed_domains:
            if urlparse(url).netloc.lower() not in allowed_domains:
                return False
        if exclude_regexes and any(rx.search(url) for rx in exclude_regexes):
            return False
        if include_regexes and not any(rx.search(url) for rx in include_regexes):
            return False
        return True

    def _build_progress(self, queue: CrawlerQueue, start_time: float) -> dict:
        elapsed = max(time.perf_counter() - start_time, 1e-9)
        q_stats = queue.get_stats()
        s_stats = self.semaphore_manager.get_stats()
        completed = q_stats["processed"] + q_stats["failed"]
        return {
            "processed": q_stats["processed"],
            "queued": q_stats["queued"],
            "failed": q_stats["failed"],
            "in_progress": q_stats["in_progress"],
            "active_tasks": s_stats["active_tasks"],
            "visited": len(self.visited_urls),
            "elapsed_seconds": round(elapsed, 3),
            "pages_per_second": round(completed / elapsed, 2),
        }

    async def crawl(
        self,
        start_urls: list[str],
        max_pages: int = 100,
        same_domain_only: bool = True,
        max_depth: int | None = None,
        include_patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
        progress_callback: Callable[[dict], None] | None = None,
    ) -> dict[str, dict]:
        if not isinstance(max_pages, int) or isinstance(max_pages, bool) or max_pages < 1:
            raise ValueError("max_pages must be an integer >= 1")
        effective_max_depth = self.max_depth if max_depth is None else max_depth
        if not isinstance(effective_max_depth, int) or isinstance(effective_max_depth, bool) or effective_max_depth < 0:
            raise ValueError("max_depth must be an integer >= 0")

        eff_include = self.include_patterns if include_patterns is None else list(include_patterns)
        eff_exclude = self.exclude_patterns if exclude_patterns is None else list(exclude_patterns)
        include_regexes = self._compile_patterns(eff_include, "include_patterns")
        exclude_regexes = self._compile_patterns(eff_exclude, "exclude_patterns")

        self.visited_urls = set()
        self.failed_urls = {}
        self.processed_urls = {}
        queue = self._custom_queue if self._custom_queue is not None else CrawlerQueue()
        self.queue = queue

        allowed_domains: set[str] = set()
        normalized_starts: list[str] = []
        for raw_url in start_urls:
            clean = queue.normalize_url(raw_url)
            if self._is_valid_http_url(clean):
                allowed_domains.add(urlparse(clean).netloc.lower())
                normalized_starts.append(clean)

        for url in normalized_starts:
            if self._should_enqueue(url, allowed_domains, same_domain_only, include_regexes, exclude_regexes):
                queue.add_url(url, priority=effective_max_depth, depth=0)

        if queue.is_empty():
            return {}

        start_time = time.perf_counter()
        condition = asyncio.Condition()
        active_workers = 0
        claimed_pages = 0

        async def worker() -> None:
            nonlocal active_workers, claimed_pages
            while True:
                async with condition:
                    while queue.is_empty() and active_workers > 0 and claimed_pages < max_pages:
                        await condition.wait()

                    if claimed_pages >= max_pages or (queue.is_empty() and active_workers == 0):
                        return

                    url = await queue.get_next()
                    if url is None:
                        continue

                    claimed_pages += 1
                    active_workers += 1
                    self.visited_urls.add(url)
                    depth = queue.get_depth(url)

                try:
                    html, fetch_error = await self._fetch_url_with_error(url)
                    if html is None:
                        err_msg = fetch_error or "Unknown fetch error"
                        queue.mark_failed(url, err_msg)
                        self.failed_urls[url] = err_msg
                    else:
                        parsed = await self.parser.parse_html(html, url, same_domain_only=False)
                        parsed["depth"] = depth
                        queue.mark_processed(url)
                        self.processed_urls[url] = parsed

                        if depth < effective_max_depth:
                            next_depth = depth + 1
                            next_priority = max(0, effective_max_depth - next_depth)
                            added_any = False
                            for link in parsed.get("links", []):
                                clean_link = queue.normalize_url(link)
                                if not clean_link or clean_link in self.visited_urls or queue.has_seen(clean_link):
                                    continue
                                if self._should_enqueue(
                                    clean_link,
                                    allowed_domains,
                                    same_domain_only,
                                    include_regexes,
                                    exclude_regexes,
                                ):
                                    if queue.add_url(clean_link, priority=next_priority, depth=next_depth):
                                        added_any = True
                            if added_any:
                                async with condition:
                                    condition.notify_all()
                except Exception as error:
                    err_msg = f"{type(error).__name__}: {error}"
                    self._log_error(url, error)
                    queue.mark_failed(url, err_msg)
                    self.failed_urls[url] = err_msg
                finally:
                    progress = self._build_progress(queue, start_time)
                    self._logger.info(
                        "Progress: processed=%d queued=%d failed=%d speed=%.2f pages/s",
                        progress["processed"],
                        progress["queued"],
                        progress["failed"],
                        progress["pages_per_second"],
                    )
                    if progress_callback is not None:
                        progress_callback(progress)
                    async with condition:
                        active_workers -= 1
                        condition.notify_all()

        workers = [asyncio.create_task(worker()) for _ in range(self.max_concurrent)]
        await asyncio.gather(*workers)
        return dict(self.processed_urls)

    async def close(self):
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None
