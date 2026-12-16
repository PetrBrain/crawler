import asyncio
import sys
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from crawler.rate_limiter import RateLimiter


class RateLimiterTest(unittest.IsolatedAsyncioTestCase):
    def test_invalid_init_parameters(self):
        for bad_rps in (0, -2, True, float("inf"), float("nan"), "1"):
            with self.subTest(requests_per_second=bad_rps), self.assertRaises(ValueError):
                RateLimiter(requests_per_second=bad_rps)
        with self.assertRaises(ValueError):
            RateLimiter(per_domain="yes")
        for bad_val in (-0.1, True, float("inf"), float("nan")):
            with self.subTest(min_delay=bad_val), self.assertRaises(ValueError):
                RateLimiter(min_delay=bad_val)
            with self.subTest(jitter=bad_val), self.assertRaises(ValueError):
                RateLimiter(jitter=bad_val)
            with self.subTest(max_backoff=bad_val), self.assertRaises(ValueError):
                RateLimiter(max_backoff=bad_val)
        for bad_factor in (0.5, 0, True, float("inf")):
            with self.subTest(backoff_factor=bad_factor), self.assertRaises(ValueError):
                RateLimiter(backoff_factor=bad_factor)

    async def test_single_domain_rate_limit(self):
        limiter = RateLimiter(requests_per_second=12.5, per_domain=True)
        start = time.monotonic()
        delays = []
        for _ in range(3):
            delays.append(await limiter.acquire("example.com"))
        elapsed = time.monotonic() - start

        self.assertEqual(delays[0], 0.0)
        self.assertGreaterEqual(elapsed, 0.14)
        stats = limiter.get_stats()
        self.assertEqual(stats["total_requests"], 3)
        self.assertGreater(stats["avg_delay"], 0.0)
        self.assertGreater(stats["requests_per_second"], 0.0)

    async def test_different_domains_independent_when_per_domain_true(self):
        limiter = RateLimiter(requests_per_second=10.0, per_domain=True)
        start = time.monotonic()
        await asyncio.gather(
            limiter.acquire("alpha.test"),
            limiter.acquire("alpha.test"),
            limiter.acquire("beta.test"),
            limiter.acquire("beta.test"),
        )
        elapsed = time.monotonic() - start
        self.assertGreaterEqual(elapsed, 0.08)
        self.assertLess(elapsed, 0.25)

    async def test_global_rate_limit_across_different_domains(self):
        limiter = RateLimiter(requests_per_second=12.5, per_domain=False)
        start = time.monotonic()
        await asyncio.gather(
            limiter.acquire("alpha.test"),
            limiter.acquire("beta.test"),
            limiter.acquire("gamma.test"),
        )
        elapsed = time.monotonic() - start
        self.assertGreaterEqual(elapsed, 0.14)

    async def test_min_delay_and_jitter(self):
        limiter = RateLimiter(requests_per_second=1000.0, min_delay=0.06, jitter=0.02)
        await limiter.acquire("site.test")
        wait_time = await limiter.acquire("site.test")
        self.assertGreaterEqual(wait_time, 0.05)
        self.assertLessEqual(wait_time, 0.12)

    async def test_exponential_backoff_and_reset(self):
        limiter = RateLimiter(
            requests_per_second=20.0,
            per_domain=True,
            backoff_factor=2.0,
            max_backoff=0.25,
        )
        d1 = limiter.record_error("err.test")
        d2 = limiter.record_error("err.test")
        d3 = limiter.record_error("err.test")
        d4 = limiter.record_error("err.test")

        self.assertAlmostEqual(d1, 0.05, places=4)
        self.assertAlmostEqual(d2, 0.10, places=4)
        self.assertAlmostEqual(d3, 0.20, places=4)
        self.assertAlmostEqual(d4, 0.25, places=4)

        limiter.record_success("err.test")
        self.assertEqual(limiter.get_backoff_delay("err.test"), 0.0)


if __name__ == "__main__":
    unittest.main()
