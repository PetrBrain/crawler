import logging
from urllib.parse import urldefrag, urljoin, urlparse

from bs4 import BeautifulSoup, Comment, FeatureNotFound, NavigableString

logger = logging.getLogger(__name__)

_EXCLUDED_TEXT_TAGS = frozenset({"script", "style", "noscript"})
_VALID_SCHEMES = frozenset({"http", "https"})


class HTMLParser:
    def __init__(self, parser: str = "lxml", log: logging.Logger | None = None):
        self.parser = parser
        self._logger = log or logger

    async def parse_html(self, html: str, url: str, same_domain_only: bool = False) -> dict:
        result = self._empty_result(url)
        if not isinstance(html, str) or not html.strip():
            self._logger.warning("Empty or non-string HTML for URL: %s", url)
            return result

        soup = self._make_soup(html, url)
        if soup is None:
            return result

        if not soup.find():
            self._logger.warning("No HTML tags found while parsing URL: %s", url)

        metadata = self._safe_extract(
            "metadata", url, lambda: self.extract_metadata(soup), result["metadata"]
        )
        result["metadata"] = metadata
        result["title"] = metadata.get("title", "")
        result["text"] = self._safe_extract("text", url, lambda: self.extract_text(soup), "")
        result["links"] = self._safe_extract(
            "links", url, lambda: self.extract_links(soup, url, same_domain_only=same_domain_only), []
        )
        result["images"] = self._safe_extract(
            "images", url, lambda: self.extract_images(soup, url), []
        )
        result["headings"] = self._safe_extract(
            "headings", url, lambda: self.extract_headings(soup), result["headings"]
        )
        result["tables"] = self._safe_extract("tables", url, lambda: self.extract_tables(soup), [])
        result["lists"] = self._safe_extract(
            "lists", url, lambda: self.extract_lists(soup), result["lists"]
        )
        return result

    def _empty_result(self, url: str) -> dict:
        return {
            "url": url,
            "title": "",
            "text": "",
            "links": [],
            "metadata": {"title": "", "description": "", "keywords": []},
            "images": [],
            "headings": {"h1": [], "h2": [], "h3": []},
            "tables": [],
            "lists": {"ul": [], "ol": []},
        }

    def _make_soup(self, html: str, url: str) -> BeautifulSoup | None:
        try:
            return BeautifulSoup(html, self.parser)
        except FeatureNotFound:
            self._logger.warning(
                "Parser '%s' unavailable for URL %s; falling back to 'html.parser'",
                self.parser,
                url,
            )
            return BeautifulSoup(html, "html.parser")
        except Exception as error:
            self._logger.warning(
                "Failed to parse HTML for URL %s (%s: %s)", url, type(error).__name__, error
            )
            return None

    def _safe_extract(self, section: str, url: str, extractor, default):
        try:
            return extractor()
        except Exception as error:
            self._logger.warning(
                "Failed to extract %s from %s (%s: %s)",
                section,
                url,
                type(error).__name__,
                error,
            )
            return default

    @staticmethod
    def _is_valid_url(url: str) -> bool:
        try:
            parsed = urlparse(url)
        except ValueError:
            return False
        return parsed.scheme in _VALID_SCHEMES and bool(parsed.netloc)

    def extract_links(
        self,
        soup: BeautifulSoup,
        base_url: str,
        same_domain_only: bool = False,
    ) -> list[str]:
        base_netloc = urlparse(base_url).netloc.lower()
        links = []
        seen = set()

        for tag in soup.find_all("a", href=True):
            raw_href = tag.get("href")
            if not isinstance(raw_href, str):
                continue
            href = raw_href.strip()
            if not href or href.startswith("#"):
                continue

            absolute_url = urljoin(base_url, href)
            clean_url, _ = urldefrag(absolute_url)
            if not self._is_valid_url(clean_url):
                continue
            if same_domain_only and urlparse(clean_url).netloc.lower() != base_netloc:
                continue
            if clean_url not in seen:
                seen.add(clean_url)
                links.append(clean_url)

        return links

    def extract_text(self, soup: BeautifulSoup, selector: str | None = None) -> str:
        if selector is not None:
            try:
                roots = soup.select(selector)
            except Exception as error:
                self._logger.warning(
                    "Invalid CSS selector %r (%s: %s)", selector, type(error).__name__, error
                )
                return ""
        else:
            roots = [soup.body or soup]

        parts = []
        for root in roots:
            for node in root.descendants:
                if not isinstance(node, NavigableString) or isinstance(node, Comment):
                    continue
                if self._has_excluded_ancestor(node, root):
                    continue
                chunk = " ".join(str(node).split())
                if chunk:
                    parts.append(chunk)
        return " ".join(parts)

    @staticmethod
    def _has_excluded_ancestor(node: NavigableString, stop_at) -> bool:
        parent = node.parent
        while parent is not None and parent is not stop_at:
            if getattr(parent, "name", None) in _EXCLUDED_TEXT_TAGS:
                return True
            parent = parent.parent
        return getattr(stop_at, "name", None) in _EXCLUDED_TEXT_TAGS

    def extract_metadata(self, soup: BeautifulSoup) -> dict:
        title = soup.title.get_text(" ", strip=True) if soup.title else ""
        description = ""
        keywords = []

        for meta in soup.find_all("meta"):
            name = (meta.get("name") or meta.get("property") or "").strip().lower()
            content = (meta.get("content") or "").strip()
            if not content:
                continue
            if name == "description" and not description:
                description = content
            elif name == "og:description" and not description:
                description = content
            elif name == "keywords" and not keywords:
                keywords = [item.strip() for item in content.split(",") if item.strip()]

        return {
            "title": title,
            "description": description,
            "keywords": keywords,
        }

    def extract_images(self, soup: BeautifulSoup, base_url: str = "") -> list[dict]:
        images = []
        for img in soup.find_all("img", src=True):
            raw_src = img.get("src")
            if not isinstance(raw_src, str) or not raw_src.strip():
                continue
            src = raw_src.strip()
            resolved = urljoin(base_url, src) if base_url else src
            if base_url and not self._is_valid_url(resolved):
                continue
            alt = img.get("alt")
            images.append({
                "src": resolved,
                "alt": alt.strip() if isinstance(alt, str) else "",
            })
        return images

    def extract_headings(self, soup: BeautifulSoup) -> dict[str, list[str]]:
        return {
            level: [
                text
                for tag in soup.find_all(level)
                if (text := tag.get_text(" ", strip=True))
            ]
            for level in ("h1", "h2", "h3")
        }

    def extract_tables(self, soup: BeautifulSoup) -> list[list[list[str]]]:
        tables = []
        for table in soup.find_all("table"):
            rows = []
            for tr in table.find_all("tr"):
                cells = [cell.get_text(" ", strip=True) for cell in tr.find_all(["th", "td"])]
                if cells:
                    rows.append(cells)
            if rows:
                tables.append(rows)
        return tables

    def extract_lists(self, soup: BeautifulSoup) -> dict[str, list[list[str]]]:
        result = {"ul": [], "ol": []}
        for list_type in ("ul", "ol"):
            for list_tag in soup.find_all(list_type):
                items = [
                    text
                    for li in list_tag.find_all("li", recursive=False)
                    if (text := li.get_text(" ", strip=True))
                ]
                if items:
                    result[list_type].append(items)
        return result
