import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from crawler.storage import CSVStorage, DataStorage, JSONStorage, SQLiteStorage


def _sample_record(idx: int) -> dict:
    return {
        "url": f"https://example.test/page/{idx}",
        "title": f'Title "{idx}", with comma',
        "text": f"Line 1 for {idx}\nLine 2, кириллица",
        "links": [f"https://example.test/page/{idx + 1}"],
        "metadata": {"description": f"Desc {idx}", "keywords": ["ml", "async"]},
        "crawled_at": datetime(2026, 12, 16, 12, idx, 0, tzinfo=timezone.utc),
        "status_code": 200,
        "content_type": "text/html; charset=utf-8",
    }


class FlakyStorage(DataStorage):
    def __init__(self, fail_times: int, max_retries: int = 3) -> None:
        super().__init__(max_retries=max_retries, retry_delay=0.005)
        self.fail_times = fail_times
        self.attempts = 0
        self.items: list[dict] = []

    async def save(self, data: dict) -> None:
        async def _op() -> None:
            self.attempts += 1
            if self.attempts <= self.fail_times:
                raise OSError("disk busy")
            self.items.append(data)

        await self._run_with_retry(_op, label="flaky write")
        self.saved_count += 1

    async def read_all(self) -> list[dict]:
        return list(self.items)

    async def close(self) -> None:
        pass


class StorageTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp_dir.name)

    def tearDown(self):
        self.tmp_dir.cleanup()

    def test_invalid_init(self):
        with self.assertRaises(ValueError):
            JSONStorage(self.root / "a.json", buffer_size=0)
        with self.assertRaises(ValueError):
            CSVStorage(self.root / "a.csv", buffer_size=0)
        with self.assertRaises(ValueError):
            SQLiteStorage(self.root / "a.db", batch_size=0)
        with self.assertRaises(ValueError):
            JSONStorage(self.root / "a.json", max_retries=-1)

    async def test_json_storage_array_and_jsonl(self):
        json_path = self.root / "pages.json"
        async with JSONStorage(json_path, lines=False, buffer_size=2) as storage:
            await storage.save(_sample_record(1))
            await storage.save(_sample_record(2))
            await storage.save(_sample_record(3))

        self.assertEqual(storage.get_stats()["saved_count"], 3)
        loaded = await storage.read_all()
        self.assertEqual(len(loaded), 3)
        self.assertEqual(loaded[0]["url"], "https://example.test/page/1")
        self.assertEqual(loaded[2]["status_code"], 200)

        jsonl_path = self.root / "pages.jsonl"
        async with JSONStorage(jsonl_path, lines=True, buffer_size=2) as line_storage:
            await line_storage.save_batch([_sample_record(1), _sample_record(2)])
            await line_storage.save(_sample_record(3))

        lines = [ln for ln in jsonl_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
        self.assertEqual(len(lines), 3)
        loaded_lines = await line_storage.read_all()
        self.assertEqual(len(loaded_lines), 3)
        self.assertEqual(loaded_lines[1]["metadata"]["keywords"], ["ml", "async"])

    async def test_csv_storage_special_chars_and_encoding(self):
        csv_path = self.root / "pages.csv"
        async with CSVStorage(csv_path, encoding="utf-8-sig", buffer_size=2) as storage:
            await storage.save(_sample_record(1))
            await storage.save(_sample_record(2))

        self.assertEqual(storage.get_stats()["saved_count"], 2)
        rows = await storage.read_all()
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["title"], 'Title "1", with comma')
        self.assertIn("\n", rows[0]["text"])
        self.assertIn("кириллица", rows[0]["text"])
        self.assertEqual(rows[0]["links"], ["https://example.test/page/2"])
        self.assertEqual(rows[0]["metadata"]["description"], "Desc 1")
        self.assertEqual(rows[0]["status_code"], 200)

    async def test_sqlite_storage_batch_and_indexes(self):
        db_path = self.root / "crawler.db"
        storage = SQLiteStorage(db_path, batch_size=2)
        await storage.init_db()
        indexes = await storage.get_indexes()
        self.assertIn("idx_pages_url", indexes)
        self.assertIn("idx_pages_crawled_at", indexes)

        await storage.save(_sample_record(1))
        await storage.save(_sample_record(2))
        await storage.save_batch([_sample_record(3), _sample_record(4)])
        await storage.close()

        reopened = SQLiteStorage(db_path)
        rows = await reopened.read_all()
        await reopened.close()

        self.assertEqual(len(rows), 4)
        self.assertEqual(rows[0]["url"], "https://example.test/page/1")
        self.assertEqual(rows[3]["url"], "https://example.test/page/4")
        self.assertEqual(rows[0]["links"], ["https://example.test/page/2"])
        self.assertEqual(rows[0]["metadata"]["keywords"], ["ml", "async"])
        self.assertEqual(rows[0]["status_code"], 200)

    async def test_storage_write_retry_and_error_counting(self):
        recovering = FlakyStorage(fail_times=2, max_retries=3)
        await recovering.save({"url": "https://example.test/ok"})
        self.assertEqual(recovering.attempts, 3)
        self.assertEqual(recovering.get_stats(), {"saved_count": 1, "write_errors": 0})

        failing = FlakyStorage(fail_times=5, max_retries=1)
        with self.assertRaises(OSError):
            await failing.save({"url": "https://example.test/fail"})
        self.assertEqual(failing.attempts, 2)
        self.assertEqual(failing.get_stats(), {"saved_count": 0, "write_errors": 1})


if __name__ == "__main__":
    unittest.main()
