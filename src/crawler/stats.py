import html
import json
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse


class CrawlerStats:
    def __init__(self):
        self.started_at: float | None = None
        self.finished_at: float | None = None
        self.started_iso: str | None = None
        self.finished_iso: str | None = None
        self.total_pages: int = 0
        self.successful: int = 0
        self.failed: int = 0
        self.blocked: int = 0
        self.total_bytes: int = 0
        self.status_codes: Counter[int] = Counter()
        self.domains: Counter[str] = Counter()
        self.errors_by_type: Counter[str] = Counter()

    def start(self) -> None:
        self.started_at = time.perf_counter()
        self.finished_at = None
        self.started_iso = datetime.now(timezone.utc).isoformat()
        self.finished_iso = None

    def finish(self) -> None:
        if self.started_at is None:
            self.started_at = time.perf_counter()
        self.finished_at = time.perf_counter()
        self.finished_iso = datetime.now(timezone.utc).isoformat()

    @staticmethod
    def _extract_domain(url: str) -> str:
        parsed = urlparse(url)
        return parsed.netloc.lower() or "unknown"

    def record_success(self, url: str, status_code: int | None = 200, content_length: int = 0) -> None:
        self.total_pages += 1
        self.successful += 1
        self.total_bytes += max(0, int(content_length))
        if status_code is not None:
            self.status_codes[int(status_code)] += 1
        self.domains[self._extract_domain(url)] += 1

    def record_failure(
        self,
        url: str,
        status_code: int | None = None,
        error_type: str = "Error",
    ) -> None:
        self.total_pages += 1
        self.failed += 1
        if status_code is not None:
            self.status_codes[int(status_code)] += 1
        self.domains[self._extract_domain(url)] += 1
        self.errors_by_type[error_type] += 1

    def record_blocked(self, url: str) -> None:
        self.blocked += 1
        self.domains[self._extract_domain(url)] += 1

    def elapsed_seconds(self) -> float:
        if self.started_at is None:
            return 0.0
        end = self.finished_at if self.finished_at is not None else time.perf_counter()
        return max(0.0, end - self.started_at)

    def average_speed(self) -> float:
        elapsed = self.elapsed_seconds()
        if elapsed <= 0 or self.total_pages == 0:
            return 0.0
        return round(self.total_pages / elapsed, 2)

    def top_domains(self, limit: int = 10) -> list[tuple[str, int]]:
        return self.domains.most_common(limit)

    def to_dict(self, top_n: int = 10) -> dict:
        elapsed = round(self.elapsed_seconds(), 4)
        success_rate = round((self.successful / self.total_pages) * 100.0, 2) if self.total_pages else 0.0
        return {
            "total_pages": self.total_pages,
            "successful": self.successful,
            "failed": self.failed,
            "blocked": self.blocked,
            "success_rate": success_rate,
            "elapsed_seconds": elapsed,
            "pages_per_second": self.average_speed(),
            "total_bytes": self.total_bytes,
            "status_codes": {str(code): count for code, count in sorted(self.status_codes.items())},
            "top_domains": [{"domain": domain, "pages": count} for domain, count in self.top_domains(top_n)],
            "errors_by_type": dict(self.errors_by_type),
            "started_at": self.started_iso,
            "finished_at": self.finished_iso,
        }

    def export_to_json(self, filename: str | Path, top_n: int = 10) -> Path:
        path = Path(filename)
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = self.to_dict(top_n=top_n)
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        return path

    @staticmethod
    def _build_bar_svg(items: list[tuple[str, int]], bar_color: str, empty_label: str) -> str:
        if not items:
            return f"<p class='empty'>{html.escape(empty_label)}</p>"

        max_val = max(val for _, val in items) or 1
        row_h = 30
        label_w = 180
        bar_max_w = 340
        svg_w = label_w + bar_max_w + 80
        svg_h = len(items) * row_h + 16
        rows: list[str] = []

        for idx, (label, val) in enumerate(items):
            y = idx * row_h + 8
            bar_w = max(2, int((val / max_val) * bar_max_w))
            safe_label = html.escape(label[:26])
            rows.append(
                f"<text x='{label_w - 10}' y='{y + 17}' text-anchor='end' fill='#1f2937' font-size='13'>{safe_label}</text>"
                f"<rect x='{label_w}' y='{y + 4}' width='{bar_w}' height='18' rx='4' fill='{bar_color}'/>"
                f"<text x='{label_w + bar_w + 8}' y='{y + 17}' fill='#374151' font-size='13'>{val}</text>"
            )

        return (
            f"<svg viewBox='0 0 {svg_w} {svg_h}' width='100%' style='max-width:{svg_w}px' "
            f"xmlns='http://www.w3.org/2000/svg'>{''.join(rows)}</svg>"
        )

    def export_to_html_report(self, filename: str | Path, top_n: int = 10) -> Path:
        path = Path(filename)
        path.parent.mkdir(parents=True, exist_ok=True)
        data = self.to_dict(top_n=top_n)

        status_items = [(code, count) for code, count in data["status_codes"].items()]
        domain_items = [(entry["domain"], entry["pages"]) for entry in data["top_domains"]]
        error_items = list(data["errors_by_type"].items())

        status_svg = self._build_bar_svg(status_items, "#2563eb", "No status codes recorded")
        domain_svg = self._build_bar_svg(domain_items, "#059669", "No domains recorded")

        status_rows = "".join(
            f"<tr><td>{html.escape(code)}</td><td>{count}</td></tr>"
            for code, count in status_items
        ) or "<tr><td colspan='2'>No data</td></tr>"

        domain_rows = "".join(
            f"<tr><td>{html.escape(domain)}</td><td>{count}</td></tr>"
            for domain, count in domain_items
        ) or "<tr><td colspan='2'>No data</td></tr>"

        error_rows = "".join(
            f"<tr><td>{html.escape(err_type)}</td><td>{count}</td></tr>"
            for err_type, count in error_items
        ) or "<tr><td colspan='2'>No errors</td></tr>"

        document = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Crawler Report</title>
<style>
body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; margin: 32px; background: #f8fafc; color: #0f172a; }}
h1 {{ margin-bottom: 8px; }}
.meta {{ color: #475569; margin-bottom: 24px; font-size: 14px; }}
.cards {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 16px; margin-bottom: 28px; }}
.card {{ background: #ffffff; border: 1px solid #e2e8f0; border-radius: 10px; padding: 16px; }}
.card .label {{ font-size: 12px; text-transform: uppercase; color: #64748b; }}
.card .value {{ font-size: 26px; font-weight: 700; margin-top: 6px; }}
.grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(360px, 1fr)); gap: 24px; margin-bottom: 24px; }}
.panel {{ background: #ffffff; border: 1px solid #e2e8f0; border-radius: 10px; padding: 20px; }}
table {{ width: 100%; border-collapse: collapse; margin-top: 12px; font-size: 14px; }}
th, td {{ text-align: left; padding: 8px 10px; border-bottom: 1px solid #e2e8f0; }}
th {{ background: #f1f5f9; }}
.empty {{ color: #64748b; font-style: italic; }}
</style>
</head>
<body>
<h1>Async Crawler Report</h1>
<div class="meta">Started: {html.escape(str(data['started_at'] or '-'))} | Finished: {html.escape(str(data['finished_at'] or '-'))}</div>
<div class="cards">
  <div class="card"><div class="label">Total Pages</div><div class="value">{data['total_pages']}</div></div>
  <div class="card"><div class="label">Successful</div><div class="value">{data['successful']}</div></div>
  <div class="card"><div class="label">Failed</div><div class="value">{data['failed']}</div></div>
  <div class="card"><div class="label">Blocked</div><div class="value">{data['blocked']}</div></div>
  <div class="card"><div class="label">Success Rate</div><div class="value">{data['success_rate']}%</div></div>
  <div class="card"><div class="label">Avg Speed</div><div class="value">{data['pages_per_second']} p/s</div></div>
  <div class="card"><div class="label">Duration</div><div class="value">{data['elapsed_seconds']}s</div></div>
</div>
<div class="grid">
  <div class="panel">
    <h2>Status Code Distribution</h2>
    {status_svg}
    <table><thead><tr><th>Status Code</th><th>Count</th></tr></thead><tbody>{status_rows}</tbody></table>
  </div>
  <div class="panel">
    <h2>Top Domains</h2>
    {domain_svg}
    <table><thead><tr><th>Domain</th><th>Pages</th></tr></thead><tbody>{domain_rows}</tbody></table>
  </div>
</div>
<div class="panel">
  <h2>Errors by Type</h2>
  <table><thead><tr><th>Error Type</th><th>Count</th></tr></thead><tbody>{error_rows}</tbody></table>
</div>
</body>
</html>
"""
        path.write_text(document, encoding="utf-8")
        return path
