import asyncio
import logging
import math
import re
import time
from collections.abc import Callable
from datetime import datetime, timezone
from urllib.parse import urlparse

import aiohttp

from crawler.crawler_queue import CrawlerQueue
from crawler.errors import (
    CircuitBreakerOpenError,
    CrawlerError,
    NetworkError,
    PermanentError,
    TransientError,
    classify_error,
)
from crawler.html_parser import HTMLParser
from crawler.rate_limiter import RateLimiter
from crawler.retry_strategy import CircuitBreaker, RetryStrategy, get_active_retry_context
from crawler.robots_parser import RobotsParser
from crawler.semaphore_manager import SemaphoreManager
from crawler.storage import DataStorage

logger = logging.getLogger(__name__)

_VALID_SCHEMES = frozenset({"http", "https"})


class AsyncCrawler:
    def __init__(
        self,
        max_concurrent: int = 10,
        connect_timeout: float = 10.0,
        read_timeout: float = 30.0,
        total_timeout: float | None = None,
        log: logging.Logger | None = None,
        parser: HTMLParser | None = None,
        max_depth: int = 2,
        max_per_domain: int | None = None,
        include_patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
        queue: CrawlerQueue | None = None,
        semaphore_manager: SemaphoreManager | None = None,
        requests_per_second: float | None = None,
        per_domain_rate_limit: bool = True,
        respect_robots: bool = False,
        min_delay: float = 0.0,
        jitter: float = 0.0,
        backoff_factor: float = 2.0,
        max_backoff: float = 60.0,
        user_agent: str = "AsyncCrawler/1.0",
        user_agents: list[str] | None = None,
        rate_limiter: RateLimiter | None = None,
        robots_parser: RobotsParser | None = None,
        retry_strategy: RetryStrategy | None = None,
        circuit_breaker: CircuitBreaker | None = None,
        storage: DataStorage | None = None,
        storage_batch_size: int = 1,
    ):
        if not isinstance(max_concurrent, int) or isinstance(max_concurrent, bool) or max_concurrent < 1:
            raise ValueError("max_concurrent must be an integer >= 1")
        if not isinstance(max_depth, int) or isinstance(max_depth, bool) or max_depth < 0:
            raise ValueError("max_depth must be an integer >= 0")
        if not isinstance(storage_batch_size, int) or isinstance(storage_batch_size, bool) or storage_batch_size < 1:
            raise ValueError("storage_batch_size must be an integer >= 1")
        if not isinstance(respect_robots, bool):
            raise ValueError("respect_robots must be a boolean")
        if not isinstance(user_agent, str) or not user_agent.strip():
            raise ValueError("user_agent must be a non-empty string")
        if user_agents is not None:
            if not isinstance(user_agents, list) or not user_agents or not all(
                isinstance(ua, str) and ua.strip() for ua in user_agents
            ):
                raise ValueError("user_agents must be a non-empty list of non-empty strings")
        for name, value in (("connect_timeout", connect_timeout), ("read_timeout", read_timeout)):
            if (
                not isinstance(value, (int, float))
                or isinstance(value, bool)
                or not math.isfinite(value)
                or value <= 0
            ):
                raise ValueError(f"{name} must be a positive finite number")
        if total_timeout is not None:
            if (
                not isinstance(total_timeout, (int, float))
                or isinstance(total_timeout, bool)
                or not math.isfinite(total_timeout)
                or total_timeout <= 0
            ):
                raise ValueError("total_timeout must be a positive finite number")

        self.max_concurrent = max_concurrent
        self.max_depth = max_depth
        self.connect_timeout = float(connect_timeout)
        self.read_timeout = float(read_timeout)
        self.total_timeout = float(total_timeout) if total_timeout is not None else None
        self.include_patterns = list(include_patterns) if include_patterns else []
        self.exclude_patterns = list(exclude_patterns) if exclude_patterns else []
        self.respect_robots = respect_robots
        self.user_agent = user_agent.strip()
        self.user_agents = [ua.strip() for ua in user_agents] if user_agents else []
        self._ua_index = 0

        self.semaphore_manager = (
            semaphore_manager
            if semaphore_manager is not None
            else SemaphoreManager(max_concurrent=max_concurrent, max_per_domain=max_per_domain)
        )
        self._semaphore = self.semaphore_manager._global_semaphore
        self._custom_queue = queue
        self.queue = queue if queue is not None else CrawlerQueue()

        if rate_limiter is not None:
            self.rate_limiter: RateLimiter | None = rate_limiter
        elif requests_per_second is not None or min_delay > 0 or jitter > 0 or respect_robots:
            eff_rps = requests_per_second if requests_per_second is not None else 1e9
            self.rate_limiter = RateLimiter(
                requests_per_second=eff_rps,
                per_domain=per_domain_rate_limit,
                min_delay=min_delay,
                jitter=jitter,
                backoff_factor=backoff_factor,
                max_backoff=max_backoff,
            )
        else:
            self.rate_limiter = None

        self._session = None
        self._logger = log or logger
        self.parser = parser if parser is not None else HTMLParser(log=self._logger)
        self.robots_parser = (
            robots_parser
            if robots_parser is not None
            else RobotsParser(timeout=self.read_timeout, log=self._logger)
        )
        self._robots_locks: dict[str, asyncio.Lock] = {}

        self.retry_strategy: RetryStrategy | None = retry_strategy
        self.circuit_breaker: CircuitBreaker | None = circuit_breaker
        self.storage: DataStorage | None = storage
        self.storage_batch_size: int = storage_batch_size
        self._storage_buffer: list[dict] = []
        self._storage_lock = asyncio.Lock()
        self.storage_errors: int = 0

        self.visited_urls: set[str] = set()
        self.failed_urls: dict[str, str] = {}
        self.processed_urls: dict[str, dict] = {}
        self.blocked_urls: set[str] = set()
        self.error_records: list[dict] = []
        self.permanent_error_urls: set[str] = set()
        self._errors_by_type: dict[str, int] = {}

        self._total_requests: int = 0
        self._total_delay: float = 0.0
        self._first_request_at: float | None = None

    def _next_user_agent(self) -> str:
        if not self.user_agents:
            return self.user_agent
        ua = self.user_agents[self._ua_index % len(self.user_agents)]
        self._ua_index += 1
        return ua

    def _log_start(self, url: str) -> None:
        self._logger.info("Fetching URL: %s", url)

    def _log_success(self, url: str, status: int, content_length: int) -> None:
        self._logger.info("Fetched URL: %s (status=%d, chars=%d)", url, status, content_length)

    def _log_error(self, url: str, error: Exception) -> None:
        self._logger.error("Failed to fetch URL: %s (%s: %s)", url, type(error).__name__, error)

    def _build_timeout(self, scale: float = 1.0) -> aiohttp.ClientTimeout:
        return aiohttp.ClientTimeout(
            total=self.total_timeout * scale if self.total_timeout is not None else None,
            sock_connect=self.connect_timeout * scale,
            sock_read=self.read_timeout * scale,
        )

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            connector = aiohttp.TCPConnector(limit=self.max_concurrent)
            self._session = aiohttp.ClientSession(connector=connector, timeout=self._build_timeout(1.0))
        return self._session

    async def __aenter__(self):
        await self._get_session()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()

    async def _ensure_robots(self, url: str, session: aiohttp.ClientSession, ua: str) -> None:
        domain = urlparse(url).netloc.lower()
        if not domain or self.robots_parser.is_cached(domain):
            return
        lock = self._robots_locks.get(domain)
        if lock is None:
            lock = asyncio.Lock()
            self._robots_locks[domain] = lock
        async with lock:
            if not self.robots_parser.is_cached(domain):
                await self.robots_parser.fetch_robots(url, session=session, user_agent=ua)

    def _record_crawler_error(self, url: str, classified: CrawlerError, attempts: int) -> None:
        err_type = type(classified).__name__
        self._errors_by_type[err_type] = self._errors_by_type.get(err_type, 0) + 1
        if isinstance(classified, PermanentError):
            self.permanent_error_urls.add(url)
        self.error_records.append({
            "url": url,
            "error_type": err_type,
            "status_code": classified.status_code,
            "message": str(classified),
            "attempts": attempts,
        })

    async def _perform_single_fetch(
        self,
        url: str,
        session: aiohttp.ClientSession,
        domain: str,
        ua: str,
        crawl_delay: float,
        timeout_scale: float = 1.0,
    ) -> tuple[str, int, str]:
        if self.circuit_breaker is not None and not self.circuit_breaker.can_execute(domain):
            raise CircuitBreakerOpenError(
                f"Circuit breaker is open for domain {domain}",
                url=url,
            )

        async with self.semaphore_manager.acquire(url):
            delay_used = 0.0
            if self.rate_limiter is not None:
                delay_used = await self.rate_limiter.acquire(domain, extra_delay=crawl_delay)
            elif crawl_delay > 0:
                await asyncio.sleep(crawl_delay)
                delay_used = crawl_delay

            if self._first_request_at is None:
                self._first_request_at = time.monotonic()
            self._total_requests += 1
            self._total_delay += delay_used

            self._log_start(url)
            headers = {"User-Agent": ua}
            req_timeout = self._build_timeout(timeout_scale)
            try:
                async with session.get(url, headers=headers, timeout=req_timeout) as response:
                    response.raise_for_status()
                    text = await response.text()
                    status_code = response.status
                    content_type = response.headers.get("Content-Type", "")
                    if self.rate_limiter is not None:
                        self.rate_limiter.record_success(domain)
                    if self.circuit_breaker is not None:
                        self.circuit_breaker.record_success(domain)
                    self._log_success(url, status_code, len(text))
                    return text, status_code, content_type
            except (aiohttp.ClientResponseError, asyncio.TimeoutError, aiohttp.ClientError) as error:
                if self.rate_limiter is not None:
                    self.rate_limiter.record_error(domain)
                classified = classify_error(error, url=url)
                if self.circuit_breaker is not None and isinstance(classified, (TransientError, NetworkError)):
                    self.circuit_breaker.record_failure(domain)
                self._log_error(url, error)
                raise classified from error

    async def _fetch_with_meta(self, url: str) -> tuple[str | None, int | None, str, str | None]:
        session = await self._get_session()
        ua = self._next_user_agent()
        domain = urlparse(url).netloc.lower() or "default"
        crawl_delay = 0.0

        if self.respect_robots:
            await self._ensure_robots(url, session, ua)
            if not self.robots_parser.can_fetch(url, ua):
                self.blocked_urls.add(url)
                self._logger.warning("Blocked by robots.txt: %s (User-Agent=%s)", url, ua)
                return None, None, "", "Blocked by robots.txt"
            crawl_delay = self.robots_parser.get_crawl_delay(ua, url)

        if self.retry_strategy is None:
            active_retry = get_active_retry_context()
            timeout_scale = (
                active_retry[0].get_timeout_scale(active_retry[1])
                if active_retry is not None
                else 1.0
            )
            try:
                text, status_code, content_type = await self._perform_single_fetch(
                    url, session, domain, ua, crawl_delay, timeout_scale
                )
                return text, status_code, content_type, None
            except CrawlerError as error:
                self._record_crawler_error(url, error, attempts=1)
                if active_retry is not None:
                    raise
                orig = error.original_error or error
                return None, error.status_code, "", f"{type(orig).__name__}: {orig}"

        attempt_counter = 0

        async def _attempt() -> tuple[str, int, str]:
            nonlocal attempt_counter
            scale = self.retry_strategy.get_timeout_scale(attempt_counter)
            attempt_counter += 1
            return await self._perform_single_fetch(url, session, domain, ua, crawl_delay, scale)

        try:
            text, status_code, content_type = await self.retry_strategy.execute_with_retry(_attempt, url=url)
            return text, status_code, content_type, None
        except CrawlerError as error:
            self._record_crawler_error(url, error, attempts=max(1, attempt_counter))
            return None, error.status_code, "", f"{type(error).__name__}: {error}"

    async def _fetch_url_with_error(self, url: str) -> tuple[str | None, str | None]:
        text, _, _, error = await self._fetch_with_meta(url)
        return text, error

    async def _save_to_storage(self, record: dict) -> None:
        if self.storage is None:
            return
        async with self._storage_lock:
            if self.storage_batch_size <= 1:
                try:
                    await self.storage.save(record)
                except Exception as error:
                    self.storage_errors += 1
                    self._logger.error(
                        "Failed to save record for %s (%s: %s)",
                        record.get("url", ""),
                        type(error).__name__,
                        error,
                    )
                return
            self._storage_buffer.append(record)
            if len(self._storage_buffer) >= self.storage_batch_size:
                await self._flush_storage_locked()

    async def _flush_storage_locked(self) -> None:
        if self.storage is None or not self._storage_buffer:
            return
        batch = list(self._storage_buffer)
        self._storage_buffer.clear()
        try:
            await self.storage.save_batch(batch)
        except Exception as error:
            self.storage_errors += 1
            self._logger.error(
                "Failed to save batch of %d record(s) (%s: %s)",
                len(batch),
                type(error).__name__,
                error,
            )

    async def flush_storage(self) -> None:
        if self.storage is None:
            return
        async with self._storage_lock:
            await self._flush_storage_locked()
            try:
                await self.storage.flush()
            except Exception as error:
                self.storage_errors += 1
                self._logger.error("Failed to flush storage (%s: %s)", type(error).__name__, error)

    async def fetch_url(self, url: str, raise_on_error: bool = False) -> str | None:
        if raise_on_error:
            session = await self._get_session()
            ua = self._next_user_agent()
            domain = urlparse(url).netloc.lower() or "default"
            crawl_delay = 0.0
            if self.respect_robots:
                await self._ensure_robots(url, session, ua)
                if not self.robots_parser.can_fetch(url, ua):
                    self.blocked_urls.add(url)
                    self._logger.warning("Blocked by robots.txt: %s (User-Agent=%s)", url, ua)
                    raise PermanentError("Blocked by robots.txt", url=url)
                crawl_delay = self.robots_parser.get_crawl_delay(ua, url)
            text, _, _ = await self._perform_single_fetch(url, session, domain, ua, crawl_delay, 1.0)
            return text
        text, _ = await self._fetch_url_with_error(url)
        return text

    async def fetch_urls(self, urls: list[str]) -> dict[str, str]:
        unique_urls = list(dict.fromkeys(urls))
        if not unique_urls:
            return {}
        contents = await asyncio.gather(*(self.fetch_url(url) for url in unique_urls))
        return {url: content for url, content in zip(unique_urls, contents) if content is not None}

    async def fetch_and_parse(self, url: str, same_domain_only: bool = False) -> dict | None:
        html, status_code, content_type, _ = await self._fetch_with_meta(url)
        if html is None:
            return None
        parsed = await self.parser.parse_html(html, url, same_domain_only=same_domain_only)
        parsed["status_code"] = status_code
        parsed["content_type"] = content_type
        parsed["crawled_at"] = datetime.now(timezone.utc).isoformat()
        return parsed

    def get_politeness_stats(self) -> dict:
        if self._total_requests == 0 or self._first_request_at is None:
            rps = 0.0
            avg_delay = 0.0
        else:
            elapsed = max(time.monotonic() - self._first_request_at, 1e-6)
            rps = round(self._total_requests / elapsed, 2)
            avg_delay = round(self._total_delay / self._total_requests, 4)
        return {
            "total_requests": self._total_requests,
            "requests_per_second": rps,
            "avg_delay": avg_delay,
            "total_delay": round(self._total_delay, 4),
            "blocked_by_robots": len(self.blocked_urls),
        }

    def get_error_stats(self) -> dict:
        retry_stats = (
            self.retry_strategy.get_stats()
            if self.retry_strategy is not None
            else {
                "errors_by_type": dict(self._errors_by_type),
                "total_errors": sum(self._errors_by_type.values()),
                "total_retries": 0,
                "successful_retries": 0,
                "avg_retry_delay": 0.0,
                "permanent_error_urls": sorted(self.permanent_error_urls),
            }
        )
        perm_urls = sorted(self.permanent_error_urls | set(retry_stats.get("permanent_error_urls", [])))
        return {
            "errors_by_type": retry_stats["errors_by_type"],
            "total_errors": retry_stats["total_errors"],
            "total_retries": retry_stats["total_retries"],
            "successful_retries": retry_stats["successful_retries"],
            "avg_retry_delay": retry_stats["avg_retry_delay"],
            "permanent_error_urls": perm_urls,
            "circuit_breaker": self.circuit_breaker.get_stats() if self.circuit_breaker is not None else None,
            "error_records": list(self.error_records),
        }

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
        p_stats = self.get_politeness_stats()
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
            "requests_per_second": p_stats["requests_per_second"],
            "avg_delay": p_stats["avg_delay"],
            "blocked_by_robots": p_stats["blocked_by_robots"],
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
        allowed_domains: list[str] | set[str] | None = None,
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
        self.blocked_urls = set()
        queue = self._custom_queue if self._custom_queue is not None else CrawlerQueue()
        self.queue = queue

        effective_allowed_domains: set[str] = {d.lower().strip() for d in allowed_domains if d and d.strip()} if allowed_domains else set()
        normalized_starts: list[str] = []
        for raw_url in start_urls:
            clean = queue.normalize_url(raw_url)
            if self._is_valid_http_url(clean):
                if not allowed_domains:
                    effective_allowed_domains.add(urlparse(clean).netloc.lower())
                normalized_starts.append(clean)

        for url in normalized_starts:
            if self._should_enqueue(url, effective_allowed_domains, same_domain_only, include_regexes, exclude_regexes):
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
                    html, status_code, content_type, fetch_error = await self._fetch_with_meta(url)
                    if html is None:
                        err_msg = fetch_error or "Unknown fetch error"
                        queue.mark_failed(url, err_msg)
                        self.failed_urls[url] = err_msg
                    else:
                        parsed = await self.parser.parse_html(html, url, same_domain_only=False)
                        parsed["depth"] = depth
                        parsed["status_code"] = status_code
                        parsed["content_type"] = content_type
                        parsed["crawled_at"] = datetime.now(timezone.utc).isoformat()
                        queue.mark_processed(url)
                        self.processed_urls[url] = parsed
                        await self._save_to_storage(parsed)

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
                                    effective_allowed_domains,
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
                        "Progress: processed=%d queued=%d failed=%d blocked=%d speed=%.2f req/s avg_delay=%.3fs",
                        progress["processed"],
                        progress["queued"],
                        progress["failed"],
                        progress["blocked_by_robots"],
                        progress["requests_per_second"],
                        progress["avg_delay"],
                    )
                    if progress_callback is not None:
                        progress_callback(progress)
                    async with condition:
                        active_workers -= 1
                        condition.notify_all()

        workers = [asyncio.create_task(worker()) for _ in range(self.max_concurrent)]
        await asyncio.gather(*workers)
        await self.flush_storage()
        return dict(self.processed_urls)

    async def close(self):
        await self.flush_storage()
        if self.storage is not None:
            try:
                await self.storage.close()
            except Exception as error:
                self.storage_errors += 1
                self._logger.error("Failed to close storage (%s: %s)", type(error).__name__, error)
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None
