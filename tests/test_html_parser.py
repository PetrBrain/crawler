import logging
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

from bs4 import BeautifulSoup

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from crawler.html_parser import HTMLParser

SAMPLE_HTML = """
<!DOCTYPE html>
<html>
<head>
    <title>Example Page</title>
    <meta name="description" content="Sample description">
    <meta name="keywords" content="python, async, crawler">
    <style>body { color: black; }</style>
</head>
<body>
    <!-- hidden comment -->
    <script>console.log("ignore me");</script>
    <header><h1>Main Title</h1></header>
    <main id="content">
        <h2>Section One</h2>
        <p>Hello <b>world</b>!</p>
        <h3>Subsection</h3>
        <a href="/about">About</a>
        <a href="docs/guide.html#top">Guide</a>
        <a href="https://example.com/about">About Duplicate</a>
        <a href="https://external.org/page">External</a>
        <a href="#only-fragment">Anchor</a>
        <a href="mailto:test@example.com">Mail</a>
        <a href="javascript:void(0)">JS</a>
        <img src="/img/logo.png" alt="Site Logo">
        <img src="https://cdn.example.com/banner.jpg">
        <table>
            <tr><th>Name</th><th>Value</th></tr>
            <tr><td>Alpha</td><td>10</td></tr>
        </table>
        <ul>
            <li>Item A</li>
            <li>Item B</li>
        </ul>
        <ol>
            <li>Step 1</li>
            <li>Step 2</li>
        </ol>
    </main>
</body>
</html>
"""


class HTMLParserTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.parser = HTMLParser()
        self.base_url = "https://example.com/section/index.html"

    async def test_parse_valid_html(self):
        result = await self.parser.parse_html(SAMPLE_HTML, self.base_url)

        self.assertEqual(result["url"], self.base_url)
        self.assertEqual(result["title"], "Example Page")
        self.assertEqual(
            result["metadata"],
            {
                "title": "Example Page",
                "description": "Sample description",
                "keywords": ["python", "async", "crawler"],
            },
        )
        self.assertIn("Main Title", result["text"])
        self.assertIn("Hello world !", result["text"])
        self.assertNotIn("console.log", result["text"])
        self.assertNotIn("color: black", result["text"])
        self.assertNotIn("hidden comment", result["text"])

        self.assertEqual(
            result["links"],
            [
                "https://example.com/about",
                "https://example.com/section/docs/guide.html",
                "https://external.org/page",
            ],
        )
        self.assertEqual(
            result["images"],
            [
                {"src": "https://example.com/img/logo.png", "alt": "Site Logo"},
                {"src": "https://cdn.example.com/banner.jpg", "alt": ""},
            ],
        )
        self.assertEqual(
            result["headings"],
            {"h1": ["Main Title"], "h2": ["Section One"], "h3": ["Subsection"]},
        )
        self.assertEqual(result["tables"], [[["Name", "Value"], ["Alpha", "10"]]])
        self.assertEqual(
            result["lists"],
            {"ul": [["Item A", "Item B"]], "ol": [["Step 1", "Step 2"]]},
        )

    def test_extract_links_relative_and_same_domain_filter(self):
        soup = BeautifulSoup(SAMPLE_HTML, "lxml")
        all_links = self.parser.extract_links(soup, self.base_url)
        same_domain = self.parser.extract_links(soup, self.base_url, same_domain_only=True)

        self.assertIn("https://external.org/page", all_links)
        self.assertEqual(
            same_domain,
            [
                "https://example.com/about",
                "https://example.com/section/docs/guide.html",
            ],
        )

    def test_extract_text_with_selector_and_invalid_selector(self):
        soup = BeautifulSoup(SAMPLE_HTML, "lxml")
        paragraph = self.parser.extract_text(soup, selector="main p")
        self.assertEqual(paragraph, "Hello world !")

        with self.assertLogs("crawler.html_parser", level=logging.WARNING) as logs:
            invalid = self.parser.extract_text(soup, selector="div[broken==")
        self.assertEqual(invalid, "")
        self.assertIn("Invalid CSS selector", "\n".join(logs.output))

    async def test_parse_broken_html_returns_partial_data(self):
        broken_html = "<html><head><title>Broken</title></head><body><h1>Header<p>Text<a href='/ok'>Link</div></span>"
        result = await self.parser.parse_html(broken_html, "https://example.com/")

        self.assertEqual(result["title"], "Broken")
        self.assertIn("Header", result["text"])
        self.assertIn("Text", result["text"])
        self.assertEqual(result["links"], ["https://example.com/ok"])
        self.assertTrue(result["headings"]["h1"])

        unclosed_title = "<html><head><title>Unclosed<body><p>Body"
        unclosed_result = await self.parser.parse_html(unclosed_title, "https://example.com/")
        self.assertEqual(unclosed_result["url"], "https://example.com/")
        self.assertTrue(unclosed_result["title"])

    async def test_parse_empty_or_non_string_html_logs_warning(self):
        for bad_html in ("", "   ", None):
            with self.subTest(bad_html=bad_html), self.assertLogs("crawler.html_parser", level=logging.WARNING):
                result = await self.parser.parse_html(bad_html, "https://example.com/")
            self.assertEqual(result["url"], "https://example.com/")
            self.assertEqual(result["title"], "")
            self.assertEqual(result["links"], [])

    async def test_partial_results_when_single_extractor_fails(self):
        with patch.object(self.parser, "extract_tables", side_effect=RuntimeError("table failure")):
            with self.assertLogs("crawler.html_parser", level=logging.WARNING) as logs:
                result = await self.parser.parse_html(SAMPLE_HTML, self.base_url)

        self.assertEqual(result["title"], "Example Page")
        self.assertEqual(result["tables"], [])
        self.assertEqual(len(result["links"]), 3)
        self.assertIn("Failed to extract tables", "\n".join(logs.output))

    async def test_fallback_when_requested_parser_missing(self):
        parser = HTMLParser(parser="nonexistent_parser")
        with self.assertLogs("crawler.html_parser", level=logging.WARNING) as logs:
            result = await parser.parse_html("<html><title>Fallback</title><body><p>Hi</p></body></html>", self.base_url)

        self.assertEqual(result["title"], "Fallback")
        self.assertEqual(result["text"], "Hi")
        self.assertIn("falling back to 'html.parser'", "\n".join(logs.output))


if __name__ == "__main__":
    unittest.main()
