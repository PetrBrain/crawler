import asyncio

import aiohttp


class CrawlerError(Exception):
    def __init__(
        self,
        message: str,
        url: str | None = None,
        status_code: int | None = None,
        original_error: Exception | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.url = url
        self.status_code = status_code
        self.original_error = original_error
        self.retry_after = retry_after


class TransientError(CrawlerError):
    pass


class PermanentError(CrawlerError):
    pass


class NetworkError(CrawlerError):
    pass


class ParseError(CrawlerError):
    pass


class CircuitBreakerOpenError(CrawlerError):
    pass


_TRANSIENT_HTTP_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
_PERMANENT_HTTP_STATUSES = frozenset({400, 401, 403, 404, 405, 410, 422})


def _parse_retry_after(headers) -> float | None:
    if not headers:
        return None
    raw = headers.get("Retry-After")
    if raw is None:
        return None
    try:
        value = float(str(raw).strip())
    except ValueError:
        return None
    return value if value >= 0 else None


def classify_error(error: Exception, url: str | None = None) -> CrawlerError:
    if isinstance(error, CrawlerError):
        if url and not error.url:
            error.url = url
        return error

    if isinstance(error, (asyncio.TimeoutError, TimeoutError)):
        return TransientError(
            str(error) or "Request timed out",
            url=url,
            original_error=error,
        )

    if isinstance(error, aiohttp.ClientResponseError):
        status = error.status
        retry_after = _parse_retry_after(error.headers)
        msg = f"HTTP {status}: {error.message}" if error.message else f"HTTP {status}"
        if status in _TRANSIENT_HTTP_STATUSES or status >= 500:
            return TransientError(
                msg,
                url=url,
                status_code=status,
                original_error=error,
                retry_after=retry_after,
            )
        if status in _PERMANENT_HTTP_STATUSES or 400 <= status < 500:
            return PermanentError(
                msg,
                url=url,
                status_code=status,
                original_error=error,
            )
        return TransientError(
            msg,
            url=url,
            status_code=status,
            original_error=error,
            retry_after=retry_after,
        )

    if isinstance(error, aiohttp.ClientError):
        return NetworkError(
            str(error) or type(error).__name__,
            url=url,
            original_error=error,
        )

    return CrawlerError(
        str(error) or type(error).__name__,
        url=url,
        original_error=error,
    )
