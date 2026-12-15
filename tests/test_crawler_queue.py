import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from crawler.crawler_queue import CrawlerQueue


class CrawlerQueueTest(unittest.IsolatedAsyncioTestCase):
    async def test_priority_order_and_fifo_tiebreaker(self):
        queue = CrawlerQueue()
        self.assertTrue(queue.add_url("https://example.com/low", priority=1, depth=2))
        self.assertTrue(queue.add_url("https://example.com/high1", priority=10, depth=0))
        self.assertTrue(queue.add_url("https://example.com/high2", priority=10, depth=0))
        self.assertTrue(queue.add_url("https://example.com/mid", priority=5, depth=1))

        order = [
            await queue.get_next(),
            await queue.get_next(),
            await queue.get_next(),
            await queue.get_next(),
            await queue.get_next(),
        ]
        self.assertEqual(
            order,
            [
                "https://example.com/high1",
                "https://example.com/high2",
                "https://example.com/mid",
                "https://example.com/low",
                None,
            ],
        )
        self.assertEqual(queue.get_depth("https://example.com/mid"), 1)
        self.assertEqual(queue.get_depth("https://example.com/low"), 2)

    async def test_deduplication_and_fragment_normalization(self):
        queue = CrawlerQueue()
        self.assertTrue(queue.add_url("https://example.com/a#top", priority=1))
        self.assertFalse(queue.add_url("https://example.com/a#bottom", priority=5))
        self.assertFalse(queue.add_url("https://example.com/a", priority=5))
        self.assertFalse(queue.add_url("   "))

        url = await queue.get_next()
        self.assertEqual(url, "https://example.com/a")
        queue.mark_processed(url)
        self.assertFalse(queue.add_url("https://example.com/a"))

    async def test_stats_and_status_transitions(self):
        queue = CrawlerQueue()
        queue.add_url("https://example.com/1", priority=2)
        queue.add_url("https://example.com/2", priority=1)
        self.assertEqual(
            queue.get_stats(),
            {"queued": 2, "in_progress": 0, "processed": 0, "failed": 0, "total_seen": 2},
        )

        u1 = await queue.get_next()
        self.assertEqual(queue.get_stats()["in_progress"], 1)
        queue.mark_processed(u1)

        u2 = await queue.get_next()
        queue.mark_failed(u2, "HTTP 404")

        self.assertEqual(
            queue.get_stats(),
            {"queued": 0, "in_progress": 0, "processed": 1, "failed": 1, "total_seen": 2},
        )
        self.assertFalse(queue.add_url(u2))

    def test_invalid_arguments(self):
        queue = CrawlerQueue()
        with self.assertRaises(ValueError):
            queue.add_url("https://example.com", priority=True)
        with self.assertRaises(ValueError):
            queue.add_url("https://example.com", priority=1.5)
        with self.assertRaises(ValueError):
            queue.add_url("https://example.com", depth=-1)
        with self.assertRaises(ValueError):
            queue.add_url("https://example.com", depth=False)


if __name__ == "__main__":
    unittest.main()
