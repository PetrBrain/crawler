import asyncio
from contextvars import ContextVar
import logging
import math
import time
from urllib.parse import urlparse

from crawler.errors import (
    CircuitBreakerOpenError,
    CrawlerError,
    NetworkError,
    PermanentError,
    TransientError,
    classify_error,
)

logger = logging.getLogger(__name__)

_ACTIVE_RETRY_CONTEXT: ContextVar[tuple["RetryStrategy", int] | None] = ContextVar(
    "active_retry_context",
    default=None,
)


def get_active_retry_context() -> tuple["RetryStrategy", int] | None:
    return _ACTIVE_RETRY_CONTEXT.get()


class RetryStrategy:
    def __init__(
        self,
        max_retries: int = 3,
        backoff_factor: float = 2.0,
        retry_on: list[type[Exception]] | tuple[type[Exception], ...] | None = None,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
        per_type_max_retries: dict[type[Exception], int] | None = None,
        per_type_backoff: dict[type[Exception], float] | None = None,
        status_max_retries: dict[int, int] | None = None,
        status_backoff_multiplier: dict[int, float] | None = None,
        timeout_multiplier: float = 1.5,
        log: logging.Logger | None = None,
    ) -> None:
        if not isinstance(max_retries, int) or isinstance(max_retries, bool) or max_retries < 0:
            raise ValueError("max_retries must be an integer >= 0")
        for name, value, min_val in (
            ("backoff_factor", backoff_factor, 1.0),
            ("base_delay", base_delay, 0.0),
            ("max_delay", max_delay, 0.0),
            ("timeout_multiplier", timeout_multiplier, 1.0),
        ):
            if (
                not isinstance(value, (int, float))
                or isinstance(value, bool)
                or not math.isfinite(value)
                or value < min_val
            ):
                raise ValueError(f"{name} must be a finite number >= {min_val}")

        self.max_retries = max_retries
        self.backoff_factor = float(backoff_factor)
        self.retry_on: tuple[type[Exception], ...] = tuple(
            retry_on if retry_on is not None else (TransientError, NetworkError)
        )
        self.base_delay = float(base_delay)
        self.max_delay = float(max_delay)
        self.per_type_max_retries: dict[type[Exception], int] = dict(per_type_max_retries or {})
        self.per_type_backoff: dict[type[Exception], float] = dict(per_type_backoff or {})
        self.status_max_retries: dict[int, int] = (
            dict(status_max_retries)
            if status_max_retries is not None
            else {500: min(2, max_retries)}
        )
        self.status_backoff_multiplier: dict[int, float] = (
            dict(status_backoff_multiplier)
            if status_backoff_multiplier is not None
            else {429: 2.0}
        )
        self.timeout_multiplier = float(timeout_multiplier)
        self._logger = log or logger

        self._errors_by_type: dict[str, int] = {}
        self._total_errors: int = 0
        self._total_retries: int = 0
        self._successful_retries: int = 0
        self._total_retry_delay: float = 0.0
        self._permanent_error_urls: set[str] = set()

    def is_retryable(self, error: CrawlerError) -> bool:
        if isinstance(error, (PermanentError, CircuitBreakerOpenError)):
            return False
        return isinstance(error, self.retry_on)

    def get_max_retries_for(self, error: CrawlerError) -> int:
        if error.status_code is not None and error.status_code in self.status_max_retries:
            return min(self.max_retries, self.status_max_retries[error.status_code])
        for err_type, limit in self.per_type_max_retries.items():
            if isinstance(error, err_type):
                return min(self.max_retries, limit)
        return self.max_retries

    def compute_delay(self, error: CrawlerError, attempt: int) -> float:
        factor = self.backoff_factor
        for err_type, custom_factor in self.per_type_backoff.items():
            if isinstance(error, err_type):
                factor = custom_factor
                break
        multiplier = 1.0
        if error.status_code is not None and error.status_code in self.status_backoff_multiplier:
            multiplier = self.status_backoff_multiplier[error.status_code]

        delay = self.base_delay * (factor ** attempt) * multiplier
        if error.retry_after is not None:
            delay = max(delay, error.retry_after)
        return min(self.max_delay, delay)

    def get_timeout_scale(self, attempt: int) -> float:
        return self.timeout_multiplier ** max(0, attempt)

    def _record_error(self, error: CrawlerError, url: str | None) -> None:
        err_name = type(error).__name__
        self._errors_by_type[err_name] = self._errors_by_type.get(err_name, 0) + 1
        self._total_errors += 1
        target = url or error.url
        if isinstance(error, PermanentError) and target:
            self._permanent_error_urls.add(target)

    async def execute_with_retry(self, coro, *args, url: str | None = None, **kwargs):
        resolved_url = url
        if resolved_url is None and args and isinstance(args[0], str):
            resolved_url = args[0]

        attempt = 0
        while True:
            token = _ACTIVE_RETRY_CONTEXT.set((self, attempt))
            try:
                result = await coro(*args, **kwargs)
                if attempt > 0:
                    self._successful_retries += 1
                    self._logger.info(
                        "Retry succeeded for %s on attempt %d",
                        resolved_url or "<callable>",
                        attempt + 1,
                    )
                return result
            except Exception as raw_error:
                classified = classify_error(raw_error, url=resolved_url)
                self._record_error(classified, resolved_url)

                if not self.is_retryable(classified):
                    self._logger.error(
                        "Non-retryable error (%s) for %s on attempt %d: %s",
                        type(classified).__name__,
                        resolved_url or "<callable>",
                        attempt + 1,
                        classified,
                    )
                    raise classified from raw_error

                allowed_retries = self.get_max_retries_for(classified)
                if attempt >= allowed_retries:
                    self._logger.error(
                        "Retries exhausted (%s) for %s after %d attempt(s): %s",
                        type(classified).__name__,
                        resolved_url or "<callable>",
                        attempt + 1,
                        classified,
                    )
                    raise classified from raw_error

                delay = self.compute_delay(classified, attempt)
                self._total_retries += 1
                self._total_retry_delay += delay
                self._logger.warning(
                    "Retryable error (%s) for %s on attempt %d/%d; next try in %.3fs: %s",
                    type(classified).__name__,
                    resolved_url or "<callable>",
                    attempt + 1,
                    allowed_retries + 1,
                    delay,
                    classified,
                )
                if delay > 0:
                    await asyncio.sleep(delay)
                attempt += 1
            finally:
                _ACTIVE_RETRY_CONTEXT.reset(token)

    def get_stats(self) -> dict:
        avg_delay = (
            round(self._total_retry_delay / self._total_retries, 4)
            if self._total_retries > 0
            else 0.0
        )
        return {
            "errors_by_type": dict(self._errors_by_type),
            "total_errors": self._total_errors,
            "total_retries": self._total_retries,
            "successful_retries": self._successful_retries,
            "avg_retry_delay": avg_delay,
            "permanent_error_urls": sorted(self._permanent_error_urls),
        }


class CircuitBreaker:
    def __init__(
        self,
        failure_threshold: int = 5,
        recovery_timeout: float = 30.0,
        log: logging.Logger | None = None,
    ) -> None:
        if not isinstance(failure_threshold, int) or isinstance(failure_threshold, bool) or failure_threshold < 1:
            raise ValueError("failure_threshold must be an integer >= 1")
        if (
            not isinstance(recovery_timeout, (int, float))
            or isinstance(recovery_timeout, bool)
            or not math.isfinite(recovery_timeout)
            or recovery_timeout <= 0
        ):
            raise ValueError("recovery_timeout must be a positive finite number")

        self.failure_threshold = failure_threshold
        self.recovery_timeout = float(recovery_timeout)
        self._logger = log or logger
        self._state: dict[str, str] = {}
        self._failures: dict[str, int] = {}
        self._opened_at: dict[str, float] = {}
        self._open_count: dict[str, int] = {}

    @staticmethod
    def _extract_domain(domain_or_url: str) -> str:
        raw = domain_or_url.strip()
        if "://" in raw:
            return urlparse(raw).netloc.lower() or "default"
        return raw.lower() or "default"

    def get_state(self, domain_or_url: str) -> str:
        domain = self._extract_domain(domain_or_url)
        state = self._state.get(domain, "closed")
        if state == "open":
            opened = self._opened_at.get(domain, 0.0)
            if time.monotonic() - opened >= self.recovery_timeout:
                self._state[domain] = "half_open"
                return "half_open"
        return state

    def can_execute(self, domain_or_url: str) -> bool:
        return self.get_state(domain_or_url) != "open"

    def record_success(self, domain_or_url: str) -> None:
        domain = self._extract_domain(domain_or_url)
        prev = self._state.get(domain, "closed")
        self._state[domain] = "closed"
        self._failures[domain] = 0
        self._opened_at.pop(domain, None)
        if prev != "closed":
            self._logger.info("Circuit breaker closed (recovered) for domain %s", domain)

    def record_failure(self, domain_or_url: str) -> str:
        domain = self._extract_domain(domain_or_url)
        current = self.get_state(domain)
        self._failures[domain] = self._failures.get(domain, 0) + 1
        if current == "half_open" or self._failures[domain] >= self.failure_threshold:
            self._state[domain] = "open"
            self._opened_at[domain] = time.monotonic()
            self._open_count[domain] = self._open_count.get(domain, 0) + 1
            self._logger.warning(
                "Circuit breaker opened for domain %s after %d failures",
                domain,
                self._failures[domain],
            )
        return self._state.get(domain, "closed")

    def get_stats(self) -> dict:
        domains = set(self._state) | set(self._failures)
        return {
            "failure_threshold": self.failure_threshold,
            "recovery_timeout": self.recovery_timeout,
            "domains": {
                d: {
                    "state": self.get_state(d),
                    "failures": self._failures.get(d, 0),
                    "open_count": self._open_count.get(d, 0),
                }
                for d in sorted(domains)
            },
        }
