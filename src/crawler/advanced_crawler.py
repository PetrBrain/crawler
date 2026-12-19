import logging
from collections.abc import Callable
from pathlib import Path

from crawler.async_crawler import AsyncCrawler
from crawler.config import CrawlerConfig, StorageConfig
from crawler.errors import NetworkError, TransientError
from crawler.logging_config import close_logger_handlers, setup_logging
from crawler.progress import ProgressMonitor
from crawler.retry_strategy import CircuitBreaker, RetryStrategy
from crawler.sitemap_parser import SitemapParser
from crawler.stats import CrawlerStats
from crawler.storage import CSVStorage, DataStorage, JSONStorage, SQLiteStorage


class AdvancedCrawler:
    def __init__(
        self,
        config: CrawlerConfig | None = None,
        storage: DataStorage | None = None,
        log: logging.Logger | None = None,
        progress_stream=None,
    ):
        self.config = config if config is not None else CrawlerConfig()
        self._owns_logger = log is None
        if log is not None:
            self.logger = log
        else:
            self.logger = setup_logging(
                level=self.config.logging.level,
                log_file=self.config.logging.file,
                max_bytes=self.config.logging.max_bytes,
                backup_count=self.config.logging.backup_count,
                console=self.config.logging.console,
                logger_name=f"crawler.advanced.{id(self)}",
            )

        self.storage = storage if storage is not None else self._build_storage(self.config.storage)
        self.retry_strategy = self._build_retry_strategy()
        self.circuit_breaker = self._build_circuit_breaker()
        self.sitemap_parser = SitemapParser(
            timeout=self.config.read_timeout,
            user_agent=self.config.user_agent,
            log=self.logger,
        )
        self.stats = CrawlerStats()
        self._progress_stream = progress_stream

        self.crawler = AsyncCrawler(
            max_concurrent=self.config.max_concurrent,
            connect_timeout=self.config.connect_timeout,
            read_timeout=self.config.read_timeout,
            total_timeout=self.config.total_timeout,
            log=self.logger,
            max_depth=self.config.max_depth,
            max_per_domain=self.config.max_per_domain,
            include_patterns=self.config.filters.include_patterns,
            exclude_patterns=self.config.filters.exclude_patterns,
            requests_per_second=self.config.rate_limit,
            respect_robots=self.config.respect_robots,
            min_delay=self.config.min_delay,
            jitter=self.config.jitter,
            user_agent=self.config.user_agent,
            user_agents=self.config.user_agents or None,
            retry_strategy=self.retry_strategy,
            circuit_breaker=self.circuit_breaker,
            storage=self.storage,
            storage_batch_size=self.config.storage.batch_size,
        )

    @classmethod
    def from_config(
        cls,
        config_path: str | Path,
        storage: DataStorage | None = None,
        log: logging.Logger | None = None,
        progress_stream=None,
    ) -> "AdvancedCrawler":
        cfg = CrawlerConfig.from_file(config_path)
        return cls(config=cfg, storage=storage, log=log, progress_stream=progress_stream)

    def _build_storage(self, cfg: StorageConfig) -> DataStorage | None:
        if cfg.type == "none" or not cfg.output:
            return None
        if cfg.type == "json":
            return JSONStorage(cfg.output, lines=False, buffer_size=cfg.batch_size, encoding=cfg.encoding, log=self.logger)
        if cfg.type == "jsonl":
            return JSONStorage(cfg.output, lines=True, buffer_size=cfg.batch_size, encoding=cfg.encoding, log=self.logger)
        if cfg.type == "csv":
            return CSVStorage(cfg.output, buffer_size=cfg.batch_size, encoding=cfg.encoding, log=self.logger)
        if cfg.type == "sqlite":
            return SQLiteStorage(cfg.output, batch_size=cfg.batch_size, log=self.logger)
        raise ValueError(f"Unsupported storage type: {cfg.type!r}")

    def _build_retry_strategy(self) -> RetryStrategy | None:
        r = self.config.retry
        if not r.enabled:
            return None
        return RetryStrategy(
            max_retries=r.max_retries,
            backoff_factor=r.backoff_factor,
            retry_on=[TransientError, NetworkError],
            base_delay=r.base_delay,
            max_delay=r.max_delay,
            log=self.logger,
        )

    def _build_circuit_breaker(self) -> CircuitBreaker | None:
        r = self.config.retry
        if not r.enabled or r.circuit_breaker_threshold <= 0:
            return None
        return CircuitBreaker(
            failure_threshold=r.circuit_breaker_threshold,
            recovery_timeout=r.circuit_breaker_timeout,
            log=self.logger,
        )

    async def __aenter__(self) -> "AdvancedCrawler":
        await self.crawler.__aenter__()
        if isinstance(self.storage, SQLiteStorage):
            await self.storage.init_db()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close()

    async def _collect_seed_urls(
        self,
        start_urls: list[str] | None = None,
        sitemap_urls: list[str] | None = None,
    ) -> list[str]:
        seeds: list[str] = list(start_urls) if start_urls is not None else list(self.config.start_urls)
        sitemaps = list(sitemap_urls) if sitemap_urls is not None else list(self.config.sitemap_urls)
        if sitemaps:
            session = await self.crawler._get_session()
            for sitemap_url in sitemaps:
                extracted = await self.sitemap_parser.fetch_sitemap(sitemap_url, session=session)
                self.logger.info("Loaded %d URLs from sitemap %s", len(extracted), sitemap_url)
                seeds.extend(extracted)
        return list(dict.fromkeys(seeds))

    def _populate_stats(self, results: dict[str, dict]) -> None:
        error_by_url: dict[str, dict] = {}
        for rec in self.crawler.error_records:
            error_by_url[rec["url"]] = rec

        for url, page in results.items():
            text = page.get("text") or ""
            status_code = page.get("status_code")
            self.stats.record_success(
                url=url,
                status_code=status_code if status_code is not None else 200,
                content_length=len(text.encode("utf-8")),
            )

        for url in self.crawler.blocked_urls:
            self.stats.record_blocked(url)

        for url, err_msg in self.crawler.failed_urls.items():
            if url in self.crawler.blocked_urls:
                continue
            err_rec = error_by_url.get(url)
            if err_rec is not None:
                self.stats.record_failure(
                    url=url,
                    status_code=err_rec.get("status_code"),
                    error_type=str(err_rec.get("error_type", "Error")),
                )
            else:
                self.stats.record_failure(url=url, status_code=None, error_type=err_msg.split(":", 1)[0])

    async def crawl(
        self,
        start_urls: list[str] | None = None,
        sitemap_urls: list[str] | None = None,
        max_pages: int | None = None,
        max_depth: int | None = None,
        progress_callback: Callable[[dict], None] | None = None,
    ) -> dict[str, dict]:
        if isinstance(self.storage, SQLiteStorage):
            await self.storage.init_db()

        self.stats = CrawlerStats()
        self.stats.start()

        effective_max_pages = max_pages if max_pages is not None else self.config.max_pages
        effective_max_depth = max_depth if max_depth is not None else self.config.max_depth

        seeds = await self._collect_seed_urls(start_urls=start_urls, sitemap_urls=sitemap_urls)
        if not seeds:
            self.logger.warning("No start URLs or sitemap URLs provided")
            self.stats.finish()
            return {}

        monitor = ProgressMonitor(
            total=effective_max_pages,
            stream=self._progress_stream,
            enabled=self.config.show_progress,
        )
        last_progress: dict | None = None

        def _on_progress(progress: dict) -> None:
            nonlocal last_progress
            last_progress = progress
            monitor.update(progress)
            if progress_callback is not None:
                progress_callback(progress)

        self.crawler.error_records.clear()
        self.crawler.permanent_error_urls.clear()
        self.crawler._errors_by_type.clear()

        results = await self.crawler.crawl(
            start_urls=seeds,
            max_pages=effective_max_pages,
            same_domain_only=self.config.filters.same_domain_only,
            max_depth=effective_max_depth,
            include_patterns=self.config.filters.include_patterns,
            exclude_patterns=self.config.filters.exclude_patterns,
            progress_callback=_on_progress,
            allowed_domains=self.config.filters.allowed_domains or None,
        )
        monitor.finish(last_progress)
        self._populate_stats(results)
        self.stats.finish()
        return results

    def get_stats(self) -> dict:
        return self.stats.to_dict()

    def export_to_json(self, filename: str | Path) -> Path:
        return self.stats.export_to_json(filename)

    def export_to_html_report(self, filename: str | Path) -> Path:
        return self.stats.export_to_html_report(filename)

    async def close(self) -> None:
        await self.crawler.close()
        if self._owns_logger:
            close_logger_handlers(self.logger)
