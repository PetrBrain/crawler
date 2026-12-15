import asyncio
from contextlib import asynccontextmanager
from urllib.parse import urlparse


class SemaphoreManager:
    def __init__(self, max_concurrent: int = 10, max_per_domain: int | None = None) -> None:
        if not isinstance(max_concurrent, int) or isinstance(max_concurrent, bool) or max_concurrent < 1:
            raise ValueError("max_concurrent must be an integer >= 1")
        if max_per_domain is None:
            max_per_domain = max_concurrent
        if not isinstance(max_per_domain, int) or isinstance(max_per_domain, bool) or max_per_domain < 1:
            raise ValueError("max_per_domain must be an integer >= 1")

        self.max_concurrent = max_concurrent
        self.max_per_domain = max_per_domain
        self._global_semaphore = asyncio.Semaphore(max_concurrent)
        self._domain_semaphores: dict[str, asyncio.Semaphore] = {}

        self.active_tasks: int = 0
        self.peak_active_tasks: int = 0
        self._active_per_domain: dict[str, int] = {}
        self._peak_per_domain: dict[str, int] = {}

    @staticmethod
    def extract_domain(url: str) -> str:
        parsed = urlparse(url)
        return parsed.netloc.lower() or "default"

    def _get_domain_semaphore(self, domain: str) -> asyncio.Semaphore:
        sem = self._domain_semaphores.get(domain)
        if sem is None:
            sem = asyncio.Semaphore(self.max_per_domain)
            self._domain_semaphores[domain] = sem
        return sem

    @asynccontextmanager
    async def acquire(self, url: str):
        domain = self.extract_domain(url)
        domain_sem = self._get_domain_semaphore(domain)

        async with domain_sem:
            async with self._global_semaphore:
                self.active_tasks += 1
                self.peak_active_tasks = max(self.peak_active_tasks, self.active_tasks)

                domain_active = self._active_per_domain.get(domain, 0) + 1
                self._active_per_domain[domain] = domain_active
                self._peak_per_domain[domain] = max(
                    self._peak_per_domain.get(domain, 0),
                    domain_active,
                )
                try:
                    yield
                finally:
                    self.active_tasks -= 1
                    remaining = self._active_per_domain.get(domain, 1) - 1
                    if remaining <= 0:
                        self._active_per_domain.pop(domain, None)
                    else:
                        self._active_per_domain[domain] = remaining

    def get_stats(self) -> dict:
        return {
            "max_concurrent": self.max_concurrent,
            "max_per_domain": self.max_per_domain,
            "active_tasks": self.active_tasks,
            "peak_active_tasks": self.peak_active_tasks,
            "active_per_domain": dict(self._active_per_domain),
            "peak_per_domain": dict(self._peak_per_domain),
        }
