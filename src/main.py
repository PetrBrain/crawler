import asyncio
import json
import logging
import time
from pathlib import Path

from crawler.advanced_crawler import AdvancedCrawler
from crawler.async_crawler import AsyncCrawler
from crawler.config import CrawlerConfig, LoggingConfig, StorageConfig
from crawler.errors import NetworkError, TransientError
from crawler.retry_strategy import CircuitBreaker, RetryStrategy
from crawler.storage import CSVStorage, JSONStorage, SQLiteStorage

DEMO_URLS = [
    "https://example.com",
    "https://httpbin.org/html",
    "https://httpbin.org/delay/1",
    "https://httpbin.org/delay/2",
    "https://httpbin.org/status/200",
    "https://httpbin.org/status/404",
]

PARSE_DEMO_URLS = [
    "https://example.com",
    "https://httpbin.org/html",
    "https://httpbin.org/links/5/0",
]

CRAWL_START_URLS = [
    "https://httpbin.org/links/5/0",
]

POLITE_DEMO_URLS = [
    "https://httpbin.org/html",
    "https://httpbin.org/deny",
    "https://httpbin.org/links/3/0",
]

RETRY_DEMO_URLS = [
    "https://httpbin.org/status/200",
    "https://httpbin.org/status/503",
    "https://httpbin.org/status/429",
    "https://httpbin.org/status/404",
    "https://httpbin.org/status/500",
]


async def run_sequential(urls: list[str]) -> tuple[dict[str, str], float]:
    start = time.perf_counter()
    results = {}
    async with AsyncCrawler(max_concurrent=1, connect_timeout=5.0, read_timeout=10.0) as crawler:
        for url in urls:
            content = await crawler.fetch_url(url)
            if content is not None:
                results[url] = content
    return results, time.perf_counter() - start


async def run_concurrent(urls: list[str], max_concurrent: int = 5) -> tuple[dict[str, str], float]:
    start = time.perf_counter()
    async with AsyncCrawler(max_concurrent=max_concurrent, connect_timeout=5.0, read_timeout=10.0) as crawler:
        results = await crawler.fetch_urls(urls)
    return results, time.perf_counter() - start


async def run_parse_demo(urls: list[str], max_concurrent: int = 5) -> list[dict]:
    summaries = []
    async with AsyncCrawler(max_concurrent=max_concurrent, connect_timeout=5.0, read_timeout=10.0) as crawler:
        parsed_pages = await asyncio.gather(*(crawler.fetch_and_parse(url) for url in urls))
    for page in parsed_pages:
        if page is None:
            continue
        summaries.append({
            "url": page["url"],
            "title": page["title"],
            "text_length": len(page["text"]),
            "links_count": len(page["links"]),
            "links": page["links"][:5],
            "images_count": len(page["images"]),
            "headings": page["headings"],
        })
    return summaries


async def run_crawl_demo(
    start_urls: list[str],
    max_concurrent: int = 5,
    max_per_domain: int = 3,
    max_depth: int = 2,
    max_pages: int = 20,
    output_path: Path | None = None,
) -> dict:
    def on_progress(stats: dict) -> None:
        print(
            f"  [progress] processed={stats['processed']} | queued={stats['queued']} | "
            f"failed={stats['failed']} | speed={stats['pages_per_second']:.2f} pages/s"
        )

    async with AsyncCrawler(
        max_concurrent=max_concurrent,
        max_per_domain=max_per_domain,
        max_depth=max_depth,
        connect_timeout=5.0,
        read_timeout=10.0,
    ) as crawler:
        results = await crawler.crawl(
            start_urls=start_urls,
            max_pages=max_pages,
            same_domain_only=True,
            progress_callback=on_progress,
        )
        payload = {
            "start_urls": start_urls,
            "queue_stats": crawler.queue.get_stats(),
            "semaphore_stats": crawler.semaphore_manager.get_stats(),
            "visited_count": len(crawler.visited_urls),
            "failed_urls": crawler.failed_urls,
            "pages": results,
        }

    if output_path is not None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return payload


async def run_polite_crawl_demo(
    start_urls: list[str],
    max_concurrent: int = 5,
    requests_per_second: float = 2.0,
    min_delay: float = 0.5,
    jitter: float = 0.1,
    user_agent: str = "MyBot/1.0",
    max_depth: int = 1,
    max_pages: int = 10,
) -> dict:
    def on_progress(stats: dict) -> None:
        print(
            f"  [polite] processed={stats['processed']} | failed={stats['failed']} | "
            f"blocked={stats['blocked_by_robots']} | req/s={stats['requests_per_second']:.2f} | "
            f"avg_delay={stats['avg_delay']:.3f}s"
        )

    async with AsyncCrawler(
        max_concurrent=max_concurrent,
        requests_per_second=requests_per_second,
        respect_robots=True,
        min_delay=min_delay,
        jitter=jitter,
        user_agent=user_agent,
        max_depth=max_depth,
        connect_timeout=5.0,
        read_timeout=10.0,
    ) as crawler:
        results = await crawler.crawl(
            start_urls=start_urls,
            max_pages=max_pages,
            same_domain_only=True,
            progress_callback=on_progress,
        )
        return {
            "processed_urls": list(results),
            "blocked_urls": sorted(crawler.blocked_urls),
            "politeness_stats": crawler.get_politeness_stats(),
        }


async def run_retry_demo(
    urls: list[str],
    max_retries: int = 2,
    backoff_factor: float = 2.0,
    base_delay: float = 0.5,
    output_path: Path | None = None,
) -> dict:
    retry_strategy = RetryStrategy(
        max_retries=max_retries,
        backoff_factor=backoff_factor,
        retry_on=[TransientError, NetworkError],
        base_delay=base_delay,
        max_delay=10.0,
    )
    breaker = CircuitBreaker(failure_threshold=10, recovery_timeout=5.0)
    async with AsyncCrawler(
        max_concurrent=3,
        connect_timeout=5.0,
        read_timeout=5.0,
        total_timeout=10.0,
        retry_strategy=retry_strategy,
        circuit_breaker=breaker,
    ) as crawler:
        results = await crawler.crawl(start_urls=urls, max_pages=len(urls), max_depth=0)
        report = {
            "successful_urls": sorted(results),
            "failed_urls": crawler.failed_urls,
            "error_stats": crawler.get_error_stats(),
        }

    if output_path is not None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return report


async def run_storage_demo(urls: list[str], output_dir: Path) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    json_path = output_dir / "storage_results.json"
    csv_path = output_dir / "storage_results.csv"
    db_path = output_dir / "storage_results.db"
    for p in (json_path, csv_path, db_path):
        p.unlink(missing_ok=True)

    json_storage = JSONStorage(json_path, buffer_size=2)
    async with AsyncCrawler(max_concurrent=3, storage=json_storage, storage_batch_size=2) as crawler:
        pages = await crawler.crawl(start_urls=urls, max_pages=len(urls), max_depth=0)

    records = list(pages.values())
    csv_storage = CSVStorage(csv_path, buffer_size=2)
    await csv_storage.save_batch(records)
    await csv_storage.close()

    sqlite_storage = SQLiteStorage(db_path, batch_size=2)
    await sqlite_storage.init_db()
    await sqlite_storage.save_batch(records)
    db_rows = await sqlite_storage.read_all()
    await sqlite_storage.close()

    json_rows = await json_storage.read_all()
    csv_rows = await csv_storage.read_all()
    return {
        "json_count": len(json_rows),
        "csv_count": len(csv_rows),
        "sqlite_count": len(db_rows),
        "files": {
            "json": str(json_path),
            "csv": str(csv_path),
            "sqlite": str(db_path),
        },
        "sample_record": db_rows[0] if db_rows else None,
    }


async def run_advanced_demo(config_path: Path, output_dir: Path) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    report_path = output_dir / "report.html"
    stats_path = output_dir / "stats.json"
    if config_path.exists():
        crawler = AdvancedCrawler.from_config(config_path)
    else:
        cfg = CrawlerConfig(
            start_urls=PARSE_DEMO_URLS,
            max_pages=5,
            max_depth=1,
            storage=StorageConfig(type="json", output=str(output_dir / "advanced_results.json")),
            logging=LoggingConfig(level="INFO", file=str(output_dir / "crawler.log")),
        )
        crawler = AdvancedCrawler(config=cfg)

    async with crawler:
        await crawler.crawl()
        stats = crawler.get_stats()
        crawler.export_to_json(stats_path)
        crawler.export_to_html_report(report_path)
    return stats


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    concurrent_results, concurrent_time = await run_concurrent(DEMO_URLS, max_concurrent=5)
    sequential_results, sequential_time = await run_sequential(DEMO_URLS)

    print("\nStatus per URL (concurrent run):")
    for url in DEMO_URLS:
        if url in concurrent_results:
            print(f"  OK     {url} ({len(concurrent_results[url])} chars)")
        else:
            print(f"  FAILED {url}")

    print(f"\nLoaded: {len(concurrent_results)}/{len(DEMO_URLS)} pages")
    print(f"Concurrent time: {concurrent_time:.2f}s (loaded {len(concurrent_results)})")
    print(f"Sequential time: {sequential_time:.2f}s (loaded {len(sequential_results)})")
    if concurrent_time > 0:
        print(f"Speedup: {sequential_time / concurrent_time:.2f}x")

    print("\nParsed pages summary:")
    summaries = await run_parse_demo(PARSE_DEMO_URLS)
    print(json.dumps(summaries, ensure_ascii=False, indent=2))

    output_dir = Path(__file__).resolve().parents[1] / "output"
    output_file = output_dir / "crawl_results.json"
    print("\nCrawl demo (depth & queue):")
    crawl_report = await run_crawl_demo(
        CRAWL_START_URLS,
        max_concurrent=5,
        max_per_domain=3,
        max_depth=2,
        max_pages=10,
        output_path=output_file,
    )
    print(
        f"Crawl finished: processed={crawl_report['queue_stats']['processed']}, "
        f"failed={crawl_report['queue_stats']['failed']}, saved to {output_file}"
    )

    print("\nPolite crawl demo (robots.txt + rate limiting):")
    polite_report = await run_polite_crawl_demo(POLITE_DEMO_URLS)
    print(json.dumps(polite_report, ensure_ascii=False, indent=2))

    error_report_file = output_dir / "error_report.json"
    print("\nRetry & error handling demo:")
    retry_report = await run_retry_demo(RETRY_DEMO_URLS, output_path=error_report_file)
    print(json.dumps(retry_report["error_stats"], ensure_ascii=False, indent=2))

    print("\nStorage demo (JSON, CSV, SQLite):")
    storage_report = await run_storage_demo(PARSE_DEMO_URLS, output_dir)
    print(json.dumps(storage_report, ensure_ascii=False, indent=2))

    print("\nAdvancedCrawler demo (config + stats + HTML report):")
    config_file = Path(__file__).resolve().parents[1] / "config.yaml"
    adv_stats = await run_advanced_demo(config_file, output_dir)
    print(json.dumps(adv_stats, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
