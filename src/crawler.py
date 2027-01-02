"""Асинхронный HTTP-клиент: основа будущего краулера."""

import asyncio
import logging
import ssl

import aiohttp
import certifi

from html_parser import HTMLParser
from semaphore_manager import SemaphoreManager

logger = logging.getLogger(__name__)


class AsyncCrawler:
    """Загружает веб-страницы конкурентно, не более max_concurrent сразу."""

    def __init__(
        self,
        max_concurrent: int = 10,
        connect_timeout: float = 5,
        read_timeout: float = 10,
        parser: HTMLParser | None = None,
        max_per_domain: int = 5,        
    ) -> None:
        if max_concurrent < 1:
            raise ValueError("max_concurrent должен быть не меньше 1")

        self.max_concurrent = max_concurrent
        self.errors: dict[str, str] = {}
        self.parser = parser or HTMLParser()
        self._final_urls: dict[str, str] = {}  # адреса после перенаправлений
        self._timeout = aiohttp.ClientTimeout(
            total=None,  # общее время не ограничиваем, только этапы ниже
            connect=connect_timeout,  # ожидание соединения
            sock_read=read_timeout,  # ожидание очередной порции данных
        )
        self.semaphores = SemaphoreManager(max_concurrent, max_per_domain)
        self._session: aiohttp.ClientSession | None = None

    async def __aenter__(self) -> "AsyncCrawler":
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()

    def _get_session(self) -> aiohttp.ClientSession:
        """Вернуть общую сессию, создав её при первом обращении."""
        if self._session is None or self._session.closed:
            # К сертификатам Windows добавляем список certifi.
            ssl_context = ssl.create_default_context()
            ssl_context.load_verify_locations(certifi.where())
            connector = aiohttp.TCPConnector(
                limit=self.max_concurrent,
                ssl=ssl_context,
            )
            self._session = aiohttp.ClientSession(
                connector=connector,
                timeout=self._timeout,
            )
        return self._session

    async def fetch_url(self, url: str) -> str:
        """Загрузить одну страницу. При ошибке вернуть пустую строку."""
        async with self.semaphores.limit(url):
            logger.info("Начало загрузки: %s", url)
            self.errors.pop(url, None)  # забываем ошибку прошлой попытки
            try:
                async with self._get_session().get(url) as response:
                    response.raise_for_status()  # 4xx и 5xx -> исключение
                    text = await response.text(errors="replace")
                    self._final_urls[url] = str(response.url)
            # Порядок важен: от частных ошибок к общей ClientError.
            except aiohttp.ClientResponseError as error:
                self._save_error(url, f"HTTP {error.status}")
            except asyncio.TimeoutError:
                self._save_error(url, "Таймаут")
            except aiohttp.ClientError as error:
                self._save_error(url, f"Сетевая ошибка ({type(error).__name__})")
            else:
                logger.info("Успешно: %s (%d символов)", url, len(text))
                return text
        return ""

    async def fetch_urls(self, urls: list[str]) -> dict[str, str]:
        """Загрузить список URL конкурентно.

        Возвращает только успешные страницы, неудачные попадают в errors.
        """
        unique_urls = list(dict.fromkeys(urls))  # убираем повторы
        pages = await asyncio.gather(*(self.fetch_url(url) for url in unique_urls))
        return {
            url: page
            for url, page in zip(unique_urls, pages)
            if url not in self.errors
        }

    async def fetch_and_parse(self, url: str) -> dict:
        """Загрузить страницу и извлечь из неё данные.

        Если загрузка не удалась, поля будут пустыми, а причина в errors.
        """
        html = await self.fetch_url(url)
        # Относительные ссылки считаем от адреса, куда нас перенаправил сайт.
        page = await self.parser.parse_html(html, self._final_urls.get(url, url))
        page["url"] = url
        return page

    def _save_error(self, url: str, reason: str) -> None:
        """Запомнить причину ошибки и записать её в лог."""
        self.errors[url] = reason
        logger.warning("Ошибка: %s: %s", url, reason)

    async def close(self) -> None:
        """Закрыть сессию и все её соединения."""
        if self._session is not None:
            await self._session.close()
            self._session = None
