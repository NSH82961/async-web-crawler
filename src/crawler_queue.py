"""Очередь адресов для краулера."""

import asyncio
import heapq


class CrawlerQueue:
    """Выдаёт адреса по приоритету и помнит, что с каждым из них стало.

    max_urls ограничивает, сколько всего адресов очередь выдаст.
    """

    def __init__(self, max_urls: int | None = None) -> None:
        self.max_urls = max_urls
        self.processed: set[str] = set()
        self.failed: dict[str, str] = {}
        self._heap: list[tuple[int, int, str]] = []
        self._known: set[str] = set()  # всё, что когда-либо добавляли
        self._in_progress: set[str] = set()  # выданы, но ещё не закончены
        self._taken = 0
        self._changed = asyncio.Event()

    def add_url(self, url: str, priority: int = 0) -> bool:
        """Добавить адрес. Чем больше priority, тем раньше его выдадут.

        Возвращает False, если такой адрес уже добавляли.
        """
        if url in self._known:
            return False
        self._known.add(url)
        # heapq достаёт наименьшее, поэтому приоритет берём с минусом.
        # Порядковый номер сохраняет очерёдность при равном приоритете.
        heapq.heappush(self._heap, (-priority, len(self._known), url))
        self._changed.set()
        return True

    async def get_next(self) -> str | None:
        """Вернуть следующий адрес или None, если работа закончена.

        Если очередь пуста, но кто-то ещё обрабатывает страницу, ждём:
        на ней могут найтись новые ссылки.
        """
        while True:
            if self.max_urls is not None and self._taken >= self.max_urls:
                return None
            if self._heap:
                _, _, url = heapq.heappop(self._heap)
                self._in_progress.add(url)
                self._taken += 1
                return url
            if not self._in_progress:
                return None
            self._changed.clear()
            await self._changed.wait()

    def mark_processed(self, url: str) -> None:
        """Отметить, что страница успешно обработана."""
        self.processed.add(url)
        self._finish(url)

    def mark_failed(self, url: str, error: str) -> None:
        """Отметить, что страницу обработать не удалось."""
        self.failed[url] = error
        self._finish(url)

    def get_stats(self) -> dict[str, int]:
        """Вернуть число адресов в каждом состоянии."""
        return {
            "queued": len(self._heap),
            "in_progress": len(self._in_progress),
            "processed": len(self.processed),
            "failed": len(self.failed),
        }

    def _finish(self, url: str) -> None:
        self._in_progress.discard(url)
        self._changed.set()  # будим тех, кто ждёт в get_next
