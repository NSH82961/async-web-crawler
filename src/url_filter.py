"""Фильтр ссылок: решает, по каким из них идти дальше."""

import re
from urllib.parse import urlparse


class URLFilter:
    """Проверяет ссылку по сайту и по шаблонам.

    Шаблоны это регулярные выражения, например r"/page/\\d+".
    Если allowed_domains=None, подходят любые сайты.
    """

    def __init__(
        self,
        allowed_domains: set[str] | None = None,
        include_patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
    ) -> None:
        self.allowed_domains = allowed_domains
        self._include = [re.compile(pattern) for pattern in include_patterns or []]
        self._exclude = [re.compile(pattern) for pattern in exclude_patterns or []]

    def is_allowed(self, url: str) -> bool:
        """Вернуть True, если по ссылке можно идти."""
        if self.allowed_domains is not None:
            if urlparse(url).hostname not in self.allowed_domains:
                return False
        if any(pattern.search(url) for pattern in self._exclude):
            return False
        if self._include:
            return any(pattern.search(url) for pattern in self._include)
        return True
