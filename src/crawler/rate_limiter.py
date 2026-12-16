import asyncio
import math
import random
import time
from urllib.parse import urlparse


class RateLimiter:
    def __init__(
        self,
        requests_per_second: float = 1.0,
        per_domain: bool = True,
        min_delay: float = 0.0,
        jitter: float = 0.0,
        backoff_factor: float = 2.0,
        max_backoff: float = 60.0,
    ) -> None:
        if (
            not isinstance(requests_per_second, (int, float))
            or isinstance(requests_per_second, bool)
            or not math.isfinite(requests_per_second)
            or requests_per_second <= 0
        ):
            raise ValueError("requests_per_second must be a positive finite number")
        if not isinstance(per_domain, bool):
            raise ValueError("per_domain must be a boolean")
        for name, value in (
            ("min_delay", min_delay),
            ("jitter", jitter),
            ("max_backoff", max_backoff),
        ):
            if (
                not isinstance(value, (int, float))
                or isinstance(value, bool)
                or not math.isfinite(value)
                or value < 0
            ):
                raise ValueError(f"{name} must be a non-negative finite number")
        if (
            not isinstance(backoff_factor, (int, float))
            or isinstance(backoff_factor, bool)
            or not math.isfinite(backoff_factor)
            or backoff_factor < 1.0
        ):
            raise ValueError("backoff_factor must be a finite number >= 1.0")

        self.requests_per_second = float(requests_per_second)
        self.per_domain = per_domain
        self.min_delay = float(min_delay)
        self.jitter = float(jitter)
        self.backoff_factor = float(backoff_factor)
        self.max_backoff = float(max_backoff)

        self._locks: dict[str, asyncio.Lock] = {}
        self._last_request_at: dict[str, float] = {}
        self._error_streaks: dict[str, int] = {}

        self._total_requests: int = 0
        self._total_delay: float = 0.0
        self._first_request_at: float | None = None
        self._last_any_request_at: float | None = None

    def _resolve_key(self, domain: str | None) -> str:
        if not self.per_domain:
            return "global"
        if not domain:
            return "default"
        raw = domain.strip()
        if "://" in raw:
            parsed = urlparse(raw)
            return parsed.netloc.lower() or "default"
        return raw.lower()

    def _get_lock(self, key: str) -> asyncio.Lock:
        lock = self._locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[key] = lock
        return lock

    def _base_interval(self, extra_delay: float = 0.0) -> float:
        safe_extra = extra_delay if (isinstance(extra_delay, (int, float)) and extra_delay > 0) else 0.0
        return max(1.0 / self.requests_per_second, self.min_delay, float(safe_extra))

    def get_backoff_delay(self, domain: str | None = None, extra_delay: float = 0.0) -> float:
        key = self._resolve_key(domain)
        streak = self._error_streaks.get(key, 0)
        if streak <= 0:
            return 0.0
        base = self._base_interval(extra_delay)
        return min(self.max_backoff, base * (self.backoff_factor ** (streak - 1)))

    def record_error(self, domain: str | None = None) -> float:
        key = self._resolve_key(domain)
        self._error_streaks[key] = self._error_streaks.get(key, 0) + 1
        return self.get_backoff_delay(domain)

    def record_success(self, domain: str | None = None) -> None:
        key = self._resolve_key(domain)
        self._error_streaks.pop(key, None)

    async def acquire(self, domain: str | None = None, extra_delay: float = 0.0) -> float:
        key = self._resolve_key(domain)
        lock = self._get_lock(key)
        async with lock:
            now = time.monotonic()
            base_interval = self._base_interval(extra_delay)
            backoff_delay = self.get_backoff_delay(domain, extra_delay)
            jitter_delay = random.uniform(0.0, self.jitter) if self.jitter > 0 else 0.0
            last_time = self._last_request_at.get(key)

            if last_time is None:
                wait_time = backoff_delay
            else:
                required = max(base_interval, backoff_delay) + jitter_delay
                elapsed = now - last_time
                wait_time = max(0.0, required - elapsed)

            if wait_time > 0:
                await asyncio.sleep(wait_time)

            finished = time.monotonic()
            self._last_request_at[key] = finished
            if self._first_request_at is None:
                self._first_request_at = finished
            self._last_any_request_at = finished
            self._total_requests += 1
            self._total_delay += wait_time
            return wait_time

    def get_stats(self) -> dict:
        if self._total_requests == 0 or self._first_request_at is None:
            return {
                "total_requests": 0,
                "total_delay": 0.0,
                "avg_delay": 0.0,
                "requests_per_second": 0.0,
                "error_streaks": dict(self._error_streaks),
            }
        elapsed = max(time.monotonic() - self._first_request_at, 1e-6)
        return {
            "total_requests": self._total_requests,
            "total_delay": round(self._total_delay, 4),
            "avg_delay": round(self._total_delay / self._total_requests, 4),
            "requests_per_second": round(self._total_requests / elapsed, 2),
            "error_streaks": dict(self._error_streaks),
        }
