"""Ограничение числа одновременных запросов."""

import asyncio
from collections import Counter, defaultdict
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from urllib.parse import urlparse


class SemaphoreManager:
    """Ограничивает запросы ко всем сайтам вместе и к каждому отдельно."""

    def __init__(self, max_concurrent: int = 10, max_per_domain: int = 5) -> None:
        if max_concurrent < 1 or max_per_domain < 1:
            raise ValueError("Ограничения должны быть не меньше 1")
        self._global = asyncio.Semaphore(max_concurrent)
        # У каждого сайта свой семафор, он создаётся при первом обращении.
        self._domains = defaultdict(lambda: asyncio.Semaphore(max_per_domain))
        self._active: Counter[str] = Counter()

    @asynccontextmanager
    async def limit(self, url: str) -> AsyncIterator[None]:
        """Дождаться разрешения на запрос и вернуть его после работы."""
        domain = self.get_domain(url)
        # Сначала очередь к сайту, потом общая: ожидая медленный сайт,
        # мы не занимаем общие места.
        async with self._domains[domain], self._global:
            self._active[domain] += 1
            try:
                yield
            finally:
                self._active[domain] -= 1

    def get_stats(self) -> dict:
        """Вернуть число активных запросов: всего и по сайтам."""
        by_domain = {domain: n for domain, n in self._active.items() if n > 0}
        return {"active": sum(by_domain.values()), "by_domain": by_domain}

    @staticmethod
    def get_domain(url: str) -> str:
        """Вернуть имя сайта из адреса."""        
        try:
            return urlparse(url).hostname or ""
        except ValueError:  # некорректный адрес, ошибку обработает загрузка
            return ""
