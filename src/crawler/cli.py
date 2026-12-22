import argparse
import asyncio
import webbrowser
from pathlib import Path

from crawler.advanced_crawler import AdvancedCrawler
from crawler.config import CrawlerConfig, ReportConfig, StorageConfig

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "config.yaml"

PRESETS: dict[str, dict] = {
    "demo": {
        "start_urls": [
            "https://example.com",
            "https://httpbin.org/html",
            "https://httpbin.org/status/404",
        ],
        "max_concurrent": 5,
        "max_pages": 5,
        "max_depth": 0,
        "respect_robots": False,
        "storage": {"type": "json", "output": "output/results.json", "batch_size": 1},
        "reports": {"html_report": "output/report.html", "stats_json": "output/stats.json"},
    },
    "fast": {
        "max_concurrent": 25,
        "max_pages": 100,
        "max_depth": 2,
        "respect_robots": False,
        "rate_limit": None,
        "storage": {"type": "json", "output": "output/results.json", "batch_size": 10},
        "reports": {"html_report": "output/report.html", "stats_json": "output/stats.json"},
    },
    "polite": {
        "max_concurrent": 5,
        "max_per_domain": 2,
        "max_pages": 50,
        "max_depth": 2,
        "respect_robots": True,
        "rate_limit": 2.0,
        "min_delay": 0.3,
        "storage": {"type": "sqlite", "output": "output/crawler.db", "batch_size": 10},
        "reports": {"html_report": "output/report.html", "stats_json": "output/stats.json"},
    },
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="crawler.py",
        description="Asynchronous web crawler with zero-config presets, config files, and full CLI control.",
    )
    parser.add_argument("target_urls", nargs="*", help="Start URLs (shortcut for --urls)")
    parser.add_argument("--preset", choices=sorted(PRESETS.keys()), help="Built-in preset: demo, fast, or polite")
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
    parser.add_argument("--no-report", action="store_true", help="Disable automatic report generation")
    parser.add_argument("--open", dest="open_report", action="store_true", help="Open HTML report in browser")
    parser.add_argument("--no-progress", action="store_true", help="Disable live progress output")
    return parser


def _resolve_default_config_path() -> Path | None:
    cwd_cfg = Path.cwd() / "config.yaml"
    if cwd_cfg.exists():
        return cwd_cfg
    if DEFAULT_CONFIG_PATH.exists():
        return DEFAULT_CONFIG_PATH
    return None


def build_config_from_args(args: argparse.Namespace) -> CrawlerConfig:
    explicit_urls = list(args.target_urls or []) + list(args.urls or [])

    if args.config:
        cfg = CrawlerConfig.from_file(args.config)
    elif args.preset:
        cfg = CrawlerConfig.from_dict(PRESETS[args.preset])
    elif not explicit_urls and not args.sitemap_urls:
        default_cfg = _resolve_default_config_path()
        if default_cfg is not None:
            cfg = CrawlerConfig.from_file(default_cfg)
        else:
            cfg = CrawlerConfig.from_dict(PRESETS["demo"])
    else:
        cfg = CrawlerConfig(
            respect_robots=False,
            storage=StorageConfig(type="json", output="output/results.json"),
            reports=ReportConfig(html_report="output/report.html", stats_json="output/stats.json"),
        )

    if explicit_urls:
        cfg.start_urls = list(dict.fromkeys(explicit_urls))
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
    if args.stats_json is not None:
        cfg.reports.stats_json = args.stats_json
    if args.html_report is not None:
        cfg.reports.html_report = args.html_report
    if args.no_report:
        cfg.reports.html_report = None
        cfg.reports.stats_json = None
    if args.open_report:
        cfg.reports.auto_open = True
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
        parser.error("Provide at least one URL via positional args, --urls, --sitemap, --preset demo, or --config")

    html_path: Path | None = None
    stats_path: Path | None = None

    async with AdvancedCrawler(config=cfg) as crawler:
        await crawler.crawl()
        stats = crawler.get_stats()
        if cfg.reports.stats_json:
            stats_path = crawler.export_to_json(cfg.reports.stats_json)
        if cfg.reports.html_report:
            html_path = crawler.export_to_html_report(cfg.reports.html_report)

    print(
        f"Processed: {stats['total_pages']} pages | "
        f"Successful: {stats['successful']} | "
        f"Failed: {stats['failed']} | "
        f"Speed: {stats['pages_per_second']} pages/s | "
        f"Duration: {stats['elapsed_seconds']}s"
    )
    if cfg.storage.output and cfg.storage.type != "none":
        print(f"Results:     {Path(cfg.storage.output).resolve()}")
    if stats_path is not None:
        print(f"Stats JSON:  {stats_path.resolve()}")
    if html_path is not None:
        resolved_html = html_path.resolve()
        print(f"HTML Report: {resolved_html}")
        if cfg.reports.auto_open:
            webbrowser.open(resolved_html.as_uri())

    return stats


def main(argv: list[str] | None = None) -> int:
    asyncio.run(run_cli(argv))
    return 0
