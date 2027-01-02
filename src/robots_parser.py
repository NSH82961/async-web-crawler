"""Чтение robots.txt: что сайт разрешает роботам."""

import asyncio
import logging
import re
from collections import defaultdict
from collections.abc import Awaitable, Callable
from urllib.parse import unquote, urlparse

import aiohttp

logger = logging.getLogger(__name__)

DENY_ALL = {"*": {"rules": [(False, "/")], "delay": 0.0}}


class RobotsParser:
    """Загружает robots.txt каждого сайта один раз и помнит правила.

    download это функция, которая скачивает адрес и возвращает
    пару (код ответа, текст).
    """

    def __init__(self, download: Callable[[str], Awaitable[tuple[int, str]]]) -> None:
        self._download = download
        self._cache: dict[str, dict] = {}
        self._locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)

    async def fetch_robots(self, base_url: str) -> dict:
        """Вернуть правила сайта: «имя робота -> правила и задержка»."""
        site = self._get_site(base_url)
        async with self._locks[site]:  # одновременно файл качает кто-то один
            if site not in self._cache:
                self._cache[site] = await self._load(site)
        return self._cache[site]

    def can_fetch(self, url: str, user_agent: str = "*") -> bool:
        """Проверить, можно ли роботу открыть адрес.

        Сначала нужно вызвать fetch_robots, иначе правил ещё нет.
        """
        rules = self._cache.get(self._get_site(url), {})
        parts = urlparse(url)
        path = parts.path or "/"
        if parts.query:
            path += "?" + parts.query
        # Побеждает самое длинное правило, при равенстве разрешающее.
        matches = [
            (len(pattern), allowed)
            for allowed, pattern in self._get_group(rules, user_agent)["rules"]
            if self._is_match(pattern, path)
        ]
        return max(matches)[1] if matches else True

    def get_crawl_delay(self, user_agent: str = "*", url: str | None = None) -> float:
        """Вернуть Crawl-delay сайта или 0, если он не указан.

        Без url вернёт наибольшую задержку среди загруженных сайтов.
        """
        if url is None:
            sites = list(self._cache.values())
        else:
            sites = [self._cache.get(self._get_site(url), {})]
        delays = (self._get_group(rules, user_agent)["delay"] for rules in sites)
        return max(delays, default=0.0)

    async def _load(self, site: str) -> dict:
        try:
            status, text = await self._download(f"{site}/robots.txt")
        except (aiohttp.ClientError, asyncio.TimeoutError) as error:
            # Сайт недоступен: настоящую причину покажет загрузка страницы.
            logger.warning("Не удалось загрузить robots.txt %s: %r", site, error)
            return {}
        if status >= 500:
            logger.warning("robots.txt %s: HTTP %d, сайт не обходим", site, status)
            return DENY_ALL
        if status >= 400:
            logger.info("У сайта %s нет robots.txt, разрешено всё", site)
            return {}
        return self._parse(text)

    @staticmethod
    def _parse(text: str) -> dict:
        """Превратить текст robots.txt в словарь правил."""
        groups: dict[str, dict] = {}
        agents: list[str] = []  # к кому относятся следующие правила
        reading_agents = False
        for line in text.lstrip("\ufeff").splitlines():
            name, _, value = line.partition("#")[0].partition(":")
            name, value = name.strip().lower(), value.strip()
            if name == "user-agent":
                if not reading_agents:
                    agents = []
                reading_agents = True
                agent = value.split("/")[0].lower()
                agents.append(agent)
                groups.setdefault(agent, {"rules": [], "delay": 0.0})
            elif name in ("allow", "disallow", "crawl-delay"):
                reading_agents = False
                for agent in agents:
                    if name == "crawl-delay":
                        if re.fullmatch(r"\d+(\.\d+)?", value):
                            groups[agent]["delay"] = float(value)
                    elif value:  # пустой Disallow ничего не запрещает
                        groups[agent]["rules"].append((name == "allow", value))
        return groups

    @staticmethod
    def _get_group(rules: dict, user_agent: str) -> dict:
        """Найти правила для робота, а если их нет, общие для всех."""
        name = user_agent.split("/")[0].lower()  # MyBot/1.0 -> mybot
        return rules.get(name) or rules.get("*") or {"rules": [], "delay": 0.0}

    @staticmethod
    def _is_match(pattern: str, path: str) -> bool:
        """Проверить путь по правилу: * любые символы, $ конец адреса."""
        regex = re.escape(unquote(pattern)).replace(r"\*", ".*")
        if regex.endswith(r"\$"):
            regex = regex[:-2] + "$"
        return re.match(regex, unquote(path)) is not None

    @staticmethod
    def _get_site(url: str) -> str:
        parts = urlparse(url)
        return f"{parts.scheme}://{parts.netloc}"
