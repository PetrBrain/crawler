import sys
import time
from typing import TextIO


class ProgressMonitor:
    def __init__(
        self,
        total: int,
        stream: TextIO | None = None,
        width: int = 24,
        enabled: bool = True,
        min_interval: float = 0.05,
    ):
        self.total = max(1, int(total))
        self.stream = stream if stream is not None else sys.stderr
        self.width = max(5, int(width))
        self.enabled = enabled
        self.min_interval = max(0.0, float(min_interval))
        self._last_render: float = 0.0
        self._last_line: str = ""

    @staticmethod
    def _format_eta(seconds: float | None) -> str:
        if seconds is None or seconds < 0:
            return "--:--"
        total_sec = int(round(seconds))
        minutes, secs = divmod(total_sec, 60)
        hours, minutes = divmod(minutes, 60)
        if hours > 0:
            return f"{hours:02d}:{minutes:02d}:{secs:02d}"
        return f"{minutes:02d}:{secs:02d}"

    def format_line(self, stats: dict) -> str:
        processed = int(stats.get("processed", 0))
        failed = int(stats.get("failed", 0))
        completed = processed + failed
        ratio = min(1.0, completed / self.total)
        filled = int(round(ratio * self.width))
        bar = "#" * filled + "-" * (self.width - filled)
        percent = ratio * 100.0
        speed = float(stats.get("pages_per_second", 0.0))
        active = int(stats.get("active_tasks", stats.get("in_progress", 0)))
        remaining = max(0, self.total - completed)
        eta = (remaining / speed) if speed > 0 else None
        return (
            f"\r[{bar}] {percent:5.1f}% ({completed}/{self.total}) | "
            f"speed={speed:.2f} p/s | eta={self._format_eta(eta)} | "
            f"active={active} | failed={failed}"
        )

    def update(self, stats: dict, force: bool = False) -> str:
        line = self.format_line(stats)
        self._last_line = line
        if not self.enabled:
            return line
        now = time.monotonic()
        if not force and (now - self._last_render) < self.min_interval:
            return line
        self._last_render = now
        self.stream.write(line)
        self.stream.flush()
        return line

    def finish(self, stats: dict | None = None) -> None:
        if not self.enabled:
            return
        if stats is not None:
            self.update(stats, force=True)
        elif self._last_line:
            self.stream.write(self._last_line)
        self.stream.write("\n")
        self.stream.flush()
