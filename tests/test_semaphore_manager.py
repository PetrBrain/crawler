import asyncio
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from crawler.semaphore_manager import SemaphoreManager


class SemaphoreManagerTest(unittest.IsolatedAsyncioTestCase):
    def test_invalid_init(self):
        for bad in (0, -1, True, 2.5, "3"):
            with self.subTest(max_concurrent=bad), self.assertRaises(ValueError):
                SemaphoreManager(max_concurrent=bad)
            with self.subTest(max_per_domain=bad), self.assertRaises(ValueError):
                SemaphoreManager(max_concurrent=5, max_per_domain=bad)

    async def test_per_domain_and_global_limits(self):
        manager = SemaphoreManager(max_concurrent=3, max_per_domain=1)

        async def work(url: str):
            async with manager.acquire(url):
                await asyncio.sleep(0.05)

        urls = [
            "https://alpha.test/1",
            "https://alpha.test/2",
            "https://beta.test/1",
            "https://beta.test/2",
            "https://gamma.test/1",
            "https://delta.test/1",
        ]
        await asyncio.gather(*(work(u) for u in urls))

        stats = manager.get_stats()
        self.assertEqual(stats["active_tasks"], 0)
        self.assertEqual(stats["active_per_domain"], {})
        self.assertLessEqual(stats["peak_active_tasks"], 3)
        self.assertGreaterEqual(stats["peak_active_tasks"], 2)
        for domain, peak in stats["peak_per_domain"].items():
            self.assertEqual(peak, 1, f"Domain {domain} exceeded max_per_domain=1")

    async def test_cleanup_on_exception(self):
        manager = SemaphoreManager(max_concurrent=2, max_per_domain=1)
        with self.assertRaises(RuntimeError):
            async with manager.acquire("https://fail.test/x"):
                self.assertEqual(manager.active_tasks, 1)
                raise RuntimeError("boom")

        stats = manager.get_stats()
        self.assertEqual(stats["active_tasks"], 0)
        self.assertEqual(stats["active_per_domain"], {})


if __name__ == "__main__":
    unittest.main()
