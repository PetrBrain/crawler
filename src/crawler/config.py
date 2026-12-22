import json
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import yaml

_VALID_STORAGE_TYPES = frozenset({"json", "jsonl", "csv", "sqlite", "none"})
_VALID_LOG_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})


@dataclass
class FilterConfig:
    same_domain_only: bool = True
    allowed_domains: list[str] = field(default_factory=list)
    include_patterns: list[str] = field(default_factory=list)
    exclude_patterns: list[str] = field(default_factory=list)


@dataclass
class StorageConfig:
    type: str = "json"
    output: str | None = None
    batch_size: int = 1
    encoding: str = "utf-8"

    def __post_init__(self) -> None:
        self.type = self.type.lower().strip()
        if self.type not in _VALID_STORAGE_TYPES:
            raise ValueError(f"Unsupported storage type: {self.type!r}")
        if not isinstance(self.batch_size, int) or isinstance(self.batch_size, bool) or self.batch_size < 1:
            raise ValueError("storage.batch_size must be an integer >= 1")


@dataclass
class LoggingConfig:
    level: str = "INFO"
    file: str | None = None
    max_bytes: int = 5 * 1024 * 1024
    backup_count: int = 3
    console: bool = True

    def __post_init__(self) -> None:
        self.level = self.level.upper().strip()
        if self.level not in _VALID_LOG_LEVELS:
            raise ValueError(f"Unsupported log level: {self.level!r}")
        if not isinstance(self.max_bytes, int) or self.max_bytes < 0:
            raise ValueError("logging.max_bytes must be >= 0")
        if not isinstance(self.backup_count, int) or self.backup_count < 0:
            raise ValueError("logging.backup_count must be >= 0")


@dataclass
class RetryConfig:
    enabled: bool = True
    max_retries: int = 3
    backoff_factor: float = 2.0
    base_delay: float = 0.5
    max_delay: float = 30.0
    circuit_breaker_threshold: int = 5
    circuit_breaker_timeout: float = 30.0


@dataclass
class ReportConfig:
    html_report: str | None = "output/report.html"
    stats_json: str | None = "output/stats.json"
    auto_open: bool = False


@dataclass
class CrawlerConfig:
    start_urls: list[str] = field(default_factory=list)
    sitemap_urls: list[str] = field(default_factory=list)
    max_concurrent: int = 10
    max_per_domain: int | None = None
    max_pages: int = 100
    max_depth: int = 2
    connect_timeout: float = 10.0
    read_timeout: float = 30.0
    total_timeout: float | None = None
    rate_limit: float | None = None
    min_delay: float = 0.0
    jitter: float = 0.0
    respect_robots: bool = True
    user_agent: str = "AsyncCrawler/1.0"
    user_agents: list[str] = field(default_factory=list)
    show_progress: bool = True
    filters: FilterConfig = field(default_factory=FilterConfig)
    storage: StorageConfig = field(default_factory=StorageConfig)
    logging: LoggingConfig = field(default_factory=LoggingConfig)
    retry: RetryConfig = field(default_factory=RetryConfig)
    reports: ReportConfig = field(default_factory=ReportConfig)

    def __post_init__(self) -> None:
        if not isinstance(self.max_concurrent, int) or isinstance(self.max_concurrent, bool) or self.max_concurrent < 1:
            raise ValueError("max_concurrent must be an integer >= 1")
        if not isinstance(self.max_pages, int) or isinstance(self.max_pages, bool) or self.max_pages < 1:
            raise ValueError("max_pages must be an integer >= 1")
        if not isinstance(self.max_depth, int) or isinstance(self.max_depth, bool) or self.max_depth < 0:
            raise ValueError("max_depth must be an integer >= 0")
        if self.rate_limit is not None and (isinstance(self.rate_limit, bool) or self.rate_limit <= 0):
            raise ValueError("rate_limit must be a positive number")

    @staticmethod
    def infer_storage_type(output_path: str | None, default: str = "json") -> str:
        if not output_path:
            return default
        suffix = Path(output_path).suffix.lower()
        if suffix == ".csv":
            return "csv"
        if suffix in (".db", ".sqlite", ".sqlite3"):
            return "sqlite"
        if suffix == ".jsonl":
            return "jsonl"
        if suffix == ".json":
            return "json"
        return default

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "CrawlerConfig":
        if not isinstance(data, dict):
            raise ValueError("Configuration root must be a mapping")

        crawler_section = data.get("crawler") if isinstance(data.get("crawler"), dict) else {}
        merged: dict[str, Any] = {**data, **crawler_section}

        filters_raw = data.get("filters") if isinstance(data.get("filters"), dict) else {}
        filters = FilterConfig(
            same_domain_only=bool(filters_raw.get("same_domain_only", merged.get("same_domain_only", True))),
            allowed_domains=list(filters_raw.get("allowed_domains", merged.get("allowed_domains", []))),
            include_patterns=list(filters_raw.get("include_patterns", merged.get("include_patterns", []))),
            exclude_patterns=list(filters_raw.get("exclude_patterns", merged.get("exclude_patterns", []))),
        )

        storage_raw = data.get("storage") if isinstance(data.get("storage"), dict) else {}
        output_path = storage_raw.get("output", merged.get("output"))
        storage_type = storage_raw.get(
            "type",
            merged.get("storage_type", cls.infer_storage_type(output_path, default="json" if output_path else "none")),
        )
        storage = StorageConfig(
            type=storage_type,
            output=output_path,
            batch_size=int(storage_raw.get("batch_size", merged.get("storage_batch_size", 1))),
            encoding=str(storage_raw.get("encoding", "utf-8")),
        )

        logging_raw = data.get("logging") if isinstance(data.get("logging"), dict) else {}
        log_cfg = LoggingConfig(
            level=str(logging_raw.get("level", merged.get("log_level", "INFO"))),
            file=logging_raw.get("file", merged.get("log_file")),
            max_bytes=int(logging_raw.get("max_bytes", 5 * 1024 * 1024)),
            backup_count=int(logging_raw.get("backup_count", 3)),
            console=bool(logging_raw.get("console", True)),
        )

        retry_raw = data.get("retry") if isinstance(data.get("retry"), dict) else {}
        retry_cfg = RetryConfig(
            enabled=bool(retry_raw.get("enabled", True)),
            max_retries=int(retry_raw.get("max_retries", 3)),
            backoff_factor=float(retry_raw.get("backoff_factor", 2.0)),
            base_delay=float(retry_raw.get("base_delay", 0.5)),
            max_delay=float(retry_raw.get("max_delay", 30.0)),
            circuit_breaker_threshold=int(retry_raw.get("circuit_breaker_threshold", 5)),
            circuit_breaker_timeout=float(retry_raw.get("circuit_breaker_timeout", 30.0)),
        )

        reports_raw = data.get("reports") if isinstance(data.get("reports"), dict) else {}
        reports_cfg = ReportConfig(
            html_report=reports_raw.get("html_report", merged.get("html_report", "output/report.html")),
            stats_json=reports_raw.get("stats_json", merged.get("stats_json", "output/stats.json")),
            auto_open=bool(reports_raw.get("auto_open", merged.get("auto_open", False))),
        )

        rate_limit = merged.get("rate_limit", merged.get("requests_per_second"))
        start_urls = merged.get("start_urls", merged.get("urls", []))
        sitemap_urls = merged.get("sitemap_urls", merged.get("sitemaps", []))

        return cls(
            start_urls=list(start_urls) if start_urls else [],
            sitemap_urls=list(sitemap_urls) if sitemap_urls else [],
            max_concurrent=int(merged.get("max_concurrent", 10)),
            max_per_domain=int(merged["max_per_domain"]) if merged.get("max_per_domain") is not None else None,
            max_pages=int(merged.get("max_pages", 100)),
            max_depth=int(merged.get("max_depth", 2)),
            connect_timeout=float(merged.get("connect_timeout", 10.0)),
            read_timeout=float(merged.get("read_timeout", 30.0)),
            total_timeout=float(merged["total_timeout"]) if merged.get("total_timeout") is not None else None,
            rate_limit=float(rate_limit) if rate_limit is not None else None,
            min_delay=float(merged.get("min_delay", 0.0)),
            jitter=float(merged.get("jitter", 0.0)),
            respect_robots=bool(merged.get("respect_robots", True)),
            user_agent=str(merged.get("user_agent", "AsyncCrawler/1.0")),
            user_agents=list(merged.get("user_agents", [])),
            show_progress=bool(merged.get("show_progress", True)),
            filters=filters,
            storage=storage,
            logging=log_cfg,
            retry=retry_cfg,
            reports=reports_cfg,
        )

    @classmethod
    def from_file(cls, path: str | Path) -> "CrawlerConfig":
        config_path = Path(path)
        if not config_path.exists():
            raise FileNotFoundError(f"Config file not found: {config_path}")
        raw_text = config_path.read_text(encoding="utf-8")
        suffix = config_path.suffix.lower()
        if suffix == ".json":
            data = json.loads(raw_text)
        elif suffix in (".yaml", ".yml"):
            data = yaml.safe_load(raw_text) or {}
        else:
            try:
                data = json.loads(raw_text)
            except json.JSONDecodeError:
                data = yaml.safe_load(raw_text) or {}
        return cls.from_dict(data)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
