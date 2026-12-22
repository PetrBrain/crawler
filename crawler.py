#!/usr/bin/env python3
import sys
from pathlib import Path

_SRC_DIR = Path(__file__).resolve().parent / "src"
if str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))

if __name__ == "__main__":
    from crawler.cli import main

    raise SystemExit(main())

__path__ = [str(_SRC_DIR / "crawler")]

from crawler.advanced_crawler import AdvancedCrawler
from crawler.async_crawler import AsyncCrawler
from crawler.cli import PRESETS, build_config_from_args, build_parser, main, run_cli
from crawler.config import CrawlerConfig, FilterConfig, LoggingConfig, ReportConfig, RetryConfig, StorageConfig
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
from crawler.logging_config import close_logger_handlers, setup_logging
from crawler.progress import ProgressMonitor
from crawler.rate_limiter import RateLimiter
from crawler.retry_strategy import CircuitBreaker, RetryStrategy
from crawler.robots_parser import RobotsParser
from crawler.semaphore_manager import SemaphoreManager
from crawler.sitemap_parser import SitemapParser
from crawler.stats import CrawlerStats
from crawler.storage import CSVStorage, DataStorage, JSONStorage, SQLiteStorage

__all__ = [
    "AdvancedCrawler",
    "AsyncCrawler",
    "CSVStorage",
    "CircuitBreaker",
    "CircuitBreakerOpenError",
    "CrawlerConfig",
    "CrawlerError",
    "CrawlerQueue",
    "CrawlerStats",
    "DataStorage",
    "FilterConfig",
    "HTMLParser",
    "JSONStorage",
    "LoggingConfig",
    "NetworkError",
    "PRESETS",
    "PermanentError",
    "ProgressMonitor",
    "RateLimiter",
    "ReportConfig",
    "RetryConfig",
    "RetryStrategy",
    "RobotsParser",
    "SQLiteStorage",
    "SemaphoreManager",
    "SitemapParser",
    "StorageConfig",
    "TransientError",
    "build_config_from_args",
    "build_parser",
    "classify_error",
    "close_logger_handlers",
    "main",
    "run_cli",
    "setup_logging",
]
