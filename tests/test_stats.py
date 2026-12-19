import json
import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from crawler.stats import CrawlerStats


class CrawlerStatsTest(unittest.TestCase):
    def test_stats_tracking_and_exports(self):
        stats = CrawlerStats()
        stats.start()
        stats.record_success("https://alpha.test/1", status_code=200, content_length=120)
        stats.record_success("https://alpha.test/2", status_code=200, content_length=250)
        stats.record_success("https://beta.test/1", status_code=201, content_length=80)
        stats.record_failure("https://beta.test/404", status_code=404, error_type="PermanentError")
        stats.record_blocked("https://gamma.test/private")
        time.sleep(0.01)
        stats.finish()

        data = stats.to_dict()
        self.assertEqual(data["total_pages"], 4)
        self.assertEqual(data["successful"], 3)
        self.assertEqual(data["failed"], 1)
        self.assertEqual(data["blocked"], 1)
        self.assertEqual(data["success_rate"], 75.0)
        self.assertEqual(data["total_bytes"], 450)
        self.assertEqual(data["status_codes"], {"200": 2, "201": 1, "404": 1})
        self.assertEqual(data["errors_by_type"], {"PermanentError": 1})
        self.assertGreater(data["elapsed_seconds"], 0.0)
        self.assertGreater(data["pages_per_second"], 0.0)
        self.assertEqual(data["top_domains"][0]["domain"], "alpha.test")
        self.assertEqual(data["top_domains"][0]["pages"], 2)

        with tempfile.TemporaryDirectory() as tmp:
            json_path = stats.export_to_json(Path(tmp) / "stats.json")
            loaded = json.loads(json_path.read_text(encoding="utf-8"))
            self.assertEqual(loaded["total_pages"], 4)
            self.assertEqual(loaded["status_codes"]["200"], 2)

            html_path = stats.export_to_html_report(Path(tmp) / "report.html")
            html_text = html_path.read_text(encoding="utf-8")
            self.assertIn("<svg", html_text)
            self.assertIn("alpha.test", html_text)
            self.assertIn("PermanentError", html_text)
            self.assertIn("Status Code Distribution", html_text)


if __name__ == "__main__":
    unittest.main()
