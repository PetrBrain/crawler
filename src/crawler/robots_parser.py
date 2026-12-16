import logging
import re
from urllib.parse import urlparse

import aiohttp

logger = logging.getLogger(__name__)


class RobotsParser:
    def __init__(self, timeout: float = 10.0, log: logging.Logger | None = None) -> None:
        self.timeout = float(timeout)
        self._logger = log or logger
        self._rules_cache: dict[str, dict] = {}
        self._last_domain: str | None = None

    @staticmethod
    def _extract_domain(url_or_domain: str) -> str:
        raw = url_or_domain.strip()
        if "://" in raw:
            return urlparse(raw).netloc.lower()
        return raw.lower()

    @staticmethod
    def _build_robots_url(base_url: str) -> str:
        parsed = urlparse(base_url.strip())
        scheme = parsed.scheme or "https"
        netloc = parsed.netloc or parsed.path.split("/")[0]
        return f"{scheme}://{netloc}/robots.txt"

    @staticmethod
    def _parse_rules_dict(text: str, robots_url: str, domain: str, status: int | None, fetched: bool) -> dict:
        rules_by_agent: dict[str, dict] = {}
        sitemaps: list[str] = []
        current_agents: list[str] = []
        seen_rule_in_group = False

        for raw_line in text.splitlines():
            line = raw_line.split("#", 1)[0].strip()
            if not line or ":" not in line:
                continue
            directive, value = line.split(":", 1)
            key = directive.strip().lower()
            val = value.strip()

            if key == "user-agent":
                agent = val.lower() or "*"
                if seen_rule_in_group:
                    current_agents = []
                    seen_rule_in_group = False
                if agent not in rules_by_agent:
                    rules_by_agent[agent] = {"allow": [], "disallow": [], "crawl_delay": None}
                if agent not in current_agents:
                    current_agents.append(agent)
                continue

            if key == "sitemap":
                if val:
                    sitemaps.append(val)
                continue

            if not current_agents:
                continue

            if key == "allow":
                seen_rule_in_group = True
                if val:
                    for agent in current_agents:
                        rules_by_agent[agent]["allow"].append(val)
            elif key == "disallow":
                seen_rule_in_group = True
                if val:
                    for agent in current_agents:
                        rules_by_agent[agent]["disallow"].append(val)
            elif key == "crawl-delay":
                seen_rule_in_group = True
                try:
                    delay_val = float(val)
                except ValueError:
                    delay_val = None
                if delay_val is not None and delay_val >= 0:
                    for agent in current_agents:
                        rules_by_agent[agent]["crawl_delay"] = delay_val

        return {
            "url": robots_url,
            "domain": domain,
            "status": status,
            "fetched": fetched,
            "agents": rules_by_agent,
            "sitemaps": sitemaps,
        }

    @staticmethod
    def _select_agent_rules(agents: dict[str, dict], user_agent: str) -> dict | None:
        ua_lower = (user_agent or "*").strip().lower()
        ua_token = ua_lower.split("/", 1)[0].strip()
        best_agent = None
        best_len = -1
        for agent_name in agents:
            if agent_name == "*":
                continue
            if agent_name == ua_lower or agent_name == ua_token or agent_name in ua_lower:
                if len(agent_name) > best_len:
                    best_len = len(agent_name)
                    best_agent = agent_name
        if best_agent is not None:
            return agents[best_agent]
        return agents.get("*")

    @staticmethod
    def _rule_matches(pattern: str, path: str) -> bool:
        escaped = re.escape(pattern).replace(r"\*", ".*")
        if escaped.endswith(r"\$"):
            regex = "^" + escaped[:-2] + "$"
        else:
            regex = "^" + escaped
        return re.match(regex, path) is not None

    def load_from_text(self, base_url: str, text: str, status: int | None = 200, fetched: bool = True) -> dict:
        robots_url = self._build_robots_url(base_url)
        domain = self._extract_domain(robots_url)
        summary = self._parse_rules_dict(text, robots_url, domain, status=status, fetched=fetched)
        self._rules_cache[domain] = summary
        self._last_domain = domain
        return summary

    def is_cached(self, url_or_domain: str) -> bool:
        domain = self._extract_domain(url_or_domain)
        return domain in self._rules_cache

    async def fetch_robots(
        self,
        base_url: str,
        session: aiohttp.ClientSession | None = None,
        user_agent: str = "*",
    ) -> dict:
        robots_url = self._build_robots_url(base_url)
        domain = self._extract_domain(robots_url)
        if domain in self._rules_cache:
            self._last_domain = domain
            return self._rules_cache[domain]

        own_session = session is None
        active_session = session
        if own_session:
            timeout = aiohttp.ClientTimeout(total=self.timeout)
            active_session = aiohttp.ClientSession(timeout=timeout)

        headers = {"User-Agent": user_agent} if user_agent else {}
        try:
            async with active_session.get(robots_url, headers=headers) as response:
                status = response.status
                if status == 200:
                    text = await response.text()
                    return self.load_from_text(base_url, text, status=status, fetched=True)
                if status in (401, 403):
                    self._logger.warning("robots.txt returned %d for %s; disallowing all", status, domain)
                    return self.load_from_text(base_url, "User-agent: *\nDisallow: /\n", status=status, fetched=True)
                self._logger.info("robots.txt returned %d for %s; allowing all", status, domain)
                return self.load_from_text(base_url, "", status=status, fetched=False)
        except Exception as error:
            self._logger.warning(
                "Failed to fetch robots.txt for %s (%s: %s); allowing all",
                domain,
                type(error).__name__,
                error,
            )
            return self.load_from_text(base_url, "", status=None, fetched=False)
        finally:
            if own_session and active_session is not None and not active_session.closed:
                await active_session.close()

    def can_fetch(self, url: str, user_agent: str = "*") -> bool:
        domain = self._extract_domain(url)
        entry = self._rules_cache.get(domain)
        if entry is None:
            return True
        agent_rules = self._select_agent_rules(entry["agents"], user_agent)
        if agent_rules is None:
            return True

        parsed = urlparse(url)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        best_len = -1
        best_allow = True
        for pattern in agent_rules.get("disallow", []):
            if self._rule_matches(pattern, path):
                plen = len(pattern)
                if plen > best_len:
                    best_len = plen
                    best_allow = False
        for pattern in agent_rules.get("allow", []):
            if self._rule_matches(pattern, path):
                plen = len(pattern)
                if plen >= best_len:
                    best_len = plen
                    best_allow = True
        return best_allow

    def get_crawl_delay(self, user_agent: str = "*", domain_or_url: str | None = None) -> float:
        domain = self._extract_domain(domain_or_url) if domain_or_url else self._last_domain
        if not domain:
            return 0.0
        entry = self._rules_cache.get(domain)
        if entry is None:
            return 0.0
        agent_rules = self._select_agent_rules(entry["agents"], user_agent)
        if agent_rules is None:
            return 0.0
        delay = agent_rules.get("crawl_delay")
        return float(delay) if delay is not None else 0.0
