import gzip
import logging
import xml.etree.ElementTree as ET
from urllib.parse import urlparse

import aiohttp

logger = logging.getLogger(__name__)

_VALID_SCHEMES = frozenset({"http", "https"})


class SitemapParser:
    def __init__(
        self,
        timeout: float = 15.0,
        max_depth: int = 5,
        user_agent: str = "AsyncCrawler/1.0",
        log: logging.Logger | None = None,
    ):
        if not isinstance(timeout, (int, float)) or isinstance(timeout, bool) or timeout <= 0:
            raise ValueError("timeout must be a positive number")
        if not isinstance(max_depth, int) or isinstance(max_depth, bool) or max_depth < 0:
            raise ValueError("max_depth must be an integer >= 0")
        self.timeout = float(timeout)
        self.max_depth = max_depth
        self.user_agent = user_agent
        self._logger = log or logger

    @staticmethod
    def _strip_namespace(tag: str) -> str:
        if "}" in tag:
            return tag.rsplit("}", 1)[-1].lower()
        return tag.lower()

    @staticmethod
    def _is_valid_url(url: str) -> bool:
        try:
            parsed = urlparse(url)
        except ValueError:
            return False
        return parsed.scheme in _VALID_SCHEMES and bool(parsed.netloc)

    def parse_sitemap_xml(self, xml_content: str | bytes) -> tuple[list[str], list[str]]:
        if isinstance(xml_content, bytes):
            if xml_content[:2] == b"\x1f\x8b":
                xml_content = gzip.decompress(xml_content)
            raw_text = xml_content.decode("utf-8", errors="replace")
        else:
            raw_text = xml_content

        root = ET.fromstring(raw_text.strip())
        root_name = self._strip_namespace(root.tag)
        page_urls: list[str] = []
        child_sitemaps: list[str] = []

        if root_name == "sitemapindex":
            for child in root:
                if self._strip_namespace(child.tag) != "sitemap":
                    continue
                for elem in child:
                    if self._strip_namespace(elem.tag) == "loc" and elem.text:
                        loc = elem.text.strip()
                        if self._is_valid_url(loc):
                            child_sitemaps.append(loc)
        elif root_name == "urlset":
            for child in root:
                if self._strip_namespace(child.tag) != "url":
                    continue
                for elem in child:
                    if self._strip_namespace(elem.tag) == "loc" and elem.text:
                        loc = elem.text.strip()
                        if self._is_valid_url(loc):
                            page_urls.append(loc)
        return page_urls, child_sitemaps

    async def _download(self, url: str, session: aiohttp.ClientSession) -> bytes | None:
        headers = {"User-Agent": self.user_agent}
        timeout = aiohttp.ClientTimeout(total=self.timeout)
        try:
            async with session.get(url, headers=headers, timeout=timeout) as response:
                response.raise_for_status()
                return await response.read()
        except Exception as error:
            self._logger.warning("Failed to fetch sitemap %s (%s: %s)", url, type(error).__name__, error)
            return None

    async def _fetch_recursive(
        self,
        sitemap_url: str,
        session: aiohttp.ClientSession,
        visited: set[str],
        collected: list[str],
        seen_urls: set[str],
        depth: int,
    ) -> None:
        if sitemap_url in visited or depth > self.max_depth:
            return
        visited.add(sitemap_url)

        content = await self._download(sitemap_url, session)
        if not content:
            return

        try:
            page_urls, child_sitemaps = self.parse_sitemap_xml(content)
        except Exception as error:
            self._logger.warning("Failed to parse sitemap %s (%s: %s)", sitemap_url, type(error).__name__, error)
            return

        for url in page_urls:
            if url not in seen_urls:
                seen_urls.add(url)
                collected.append(url)

        for child_url in child_sitemaps:
            await self._fetch_recursive(child_url, session, visited, collected, seen_urls, depth + 1)

    async def fetch_sitemap(
        self,
        sitemap_url: str,
        session: aiohttp.ClientSession | None = None,
    ) -> list[str]:
        if not self._is_valid_url(sitemap_url):
            raise ValueError(f"Invalid sitemap URL: {sitemap_url!r}")

        collected: list[str] = []
        visited: set[str] = set()
        seen_urls: set[str] = set()

        if session is not None:
            await self._fetch_recursive(sitemap_url, session, visited, collected, seen_urls, 0)
            return collected

        async with aiohttp.ClientSession() as own_session:
            await self._fetch_recursive(sitemap_url, own_session, visited, collected, seen_urls, 0)
        return collected
