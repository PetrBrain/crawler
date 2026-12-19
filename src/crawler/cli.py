import argparse
import asyncio

from crawler.advanced_crawler import AdvancedCrawler
from crawler.config import CrawlerConfig


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="crawler.py",
        description="Asynchronous web crawler with sitemap, storage, stats, and reporting support.",
    )
    parser.add_argument("--urls", nargs="+", help="Start URLs to crawl")
    parser.add_argument("--sitemap", nargs="+", dest="sitemap_urls", help="Sitemap URLs to extract start URLs from")
    parser.add_argument("--max-pages", type=int, help="Maximum number of pages to crawl")
    parser.add_argument("--max-depth", type=int, help="Maximum crawl depth")
    parser.add_argument("--max-concurrent", type=int, help="Maximum concurrent requests")
    parser.add_argument("--output", help="Output file path (.json, .jsonl, .csv, .db/.sqlite)")
    parser.add_argument("--config", help="Path to YAML or JSON configuration file")
    parser.add_argument(
        "--respect-robots",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Respect robots.txt directives",
    )
    parser.add_argument("--rate-limit", type=float, help="Maximum requests per second")
    parser.add_argument("--same-domain-only", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument("--log-level", choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"])
    parser.add_argument("--log-file", help="Path to rotating log file")
    parser.add_argument("--stats-json", help="Export crawl statistics to JSON file")
    parser.add_argument("--html-report", help="Export HTML report with charts")
    parser.add_argument("--no-progress", action="store_true", help="Disable live progress output")
    return parser


def build_config_from_args(args: argparse.Namespace) -> CrawlerConfig:
    if args.config:
        cfg = CrawlerConfig.from_file(args.config)
    else:
        cfg = CrawlerConfig(respect_robots=False)

    if args.urls:
        cfg.start_urls = list(args.urls)
    if args.sitemap_urls:
        cfg.sitemap_urls = list(args.sitemap_urls)
    if args.max_pages is not None:
        cfg.max_pages = args.max_pages
    if args.max_depth is not None:
        cfg.max_depth = args.max_depth
    if args.max_concurrent is not None:
        cfg.max_concurrent = args.max_concurrent
    if args.output is not None:
        cfg.storage.output = args.output
        cfg.storage.type = CrawlerConfig.infer_storage_type(args.output, default="json")
    if args.respect_robots is not None:
        cfg.respect_robots = args.respect_robots
    if args.rate_limit is not None:
        cfg.rate_limit = args.rate_limit
    if args.same_domain_only is not None:
        cfg.filters.same_domain_only = args.same_domain_only
    if args.log_level is not None:
        cfg.logging.level = args.log_level
    if args.log_file is not None:
        cfg.logging.file = args.log_file
    if args.no_progress:
        cfg.show_progress = False

    cfg.__post_init__()
    cfg.storage.__post_init__()
    cfg.logging.__post_init__()
    return cfg


async def run_cli(argv: list[str] | None = None) -> dict:
    parser = build_parser()
    args = parser.parse_args(argv)
    cfg = build_config_from_args(args)

    if not cfg.start_urls and not cfg.sitemap_urls:
        parser.error("Provide at least one URL via --urls, --sitemap, or --config")

    async with AdvancedCrawler(config=cfg) as crawler:
        await crawler.crawl()
        stats = crawler.get_stats()
        if args.stats_json:
            crawler.export_to_json(args.stats_json)
        if args.html_report:
            crawler.export_to_html_report(args.html_report)

    print(
        f"Processed: {stats['total_pages']} pages | "
        f"Successful: {stats['successful']} | "
        f"Failed: {stats['failed']} | "
        f"Speed: {stats['pages_per_second']} pages/s | "
        f"Duration: {stats['elapsed_seconds']}s"
    )
    return stats


def main(argv: list[str] | None = None) -> int:
    asyncio.run(run_cli(argv))
    return 0
