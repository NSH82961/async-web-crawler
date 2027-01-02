"""Асинхронный краулер: загрузка страниц и обход сайтов."""

import asyncio
import logging
import math
import ssl
import time
from urllib.parse import urlparse

import aiohttp
import certifi

from crawler_queue import CrawlerQueue
from html_parser import HTMLParser
from rate_limiter import RateLimiter
from robots_parser import RobotsParser
from semaphore_manager import SemaphoreManager
from url_filter import URLFilter

logger = logging.getLogger(__name__)
progress_logger = logging.getLogger("progress")


class AsyncCrawler:
    """Загружает веб-страницы конкурентно, не более max_concurrent сразу."""

    def __init__(
        self,
        max_concurrent: int = 10,
        connect_timeout: float = 5,
        read_timeout: float = 10,
        parser: HTMLParser | None = None,
        max_per_domain: int = 5,
        max_depth: int = 2,
        requests_per_second: float = math.inf,
        respect_robots: bool = False,
        min_delay: float = 0.0,
        jitter: float = 0.0,
        user_agent: str = "AsyncCrawler/1.0",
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
        self.max_depth = max_depth
        self.respect_robots = respect_robots
        self.user_agent = user_agent
        self.rate_limiter = RateLimiter(
            requests_per_second,
            min_delay=min_delay,
            jitter=jitter,
        )
        self.robots = RobotsParser(self._download_robots)
        self._reset_state()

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
                headers={"User-Agent": self.user_agent},
            )
        return self._session

    async def fetch_url(self, url: str) -> str:
        """Загрузить одну страницу. При ошибке вернуть пустую строку."""
        domain = self.semaphores.get_domain(url)
        async with self.semaphores.limit(url):
            self.errors.pop(url, None)  # забываем ошибку прошлой попытки
            if not await self._is_allowed(url, domain):
                self.blocked_urls.add(url)
                self._save_error(url, "Запрещено robots.txt")
                return ""

            await self.rate_limiter.acquire(domain)
            logger.info("Начало загрузки: %s", url)
            try:
                async with self._get_session().get(url) as response:
                    response.raise_for_status()  # 4xx и 5xx -> исключение
                    text = await response.text(errors="replace")
                    self._final_urls[url] = str(response.url)
            # Порядок важен: от частных ошибок к общей ClientError.
            except aiohttp.ClientResponseError as error:
                self._save_error(url, f"HTTP {error.status}")
                if error.status == 429 or error.status >= 500:
                    self._slow_down(domain)
            except asyncio.TimeoutError:
                self._save_error(url, "Таймаут")
                self._slow_down(domain)
            except aiohttp.ClientError as error:
                self._save_error(url, f"Сетевая ошибка ({type(error).__name__})")
                self._slow_down(domain)
            else:
                self.rate_limiter.report_success(domain)
                logger.info("Успешно: %s (%d символов)", url, len(text))
                return text
        return ""

    async def _is_allowed(self, url: str, domain: str) -> bool:
        """Проверить адрес по robots.txt и учесть Crawl-delay сайта."""
        if not self.respect_robots or not domain:
            return True
        await self.robots.fetch_robots(url)
        delay = self.robots.get_crawl_delay(self.user_agent, url)
        self.rate_limiter.set_delay(domain, delay)
        return self.robots.can_fetch(url, self.user_agent)

    async def _download_robots(self, url: str) -> tuple[int, str]:
        """Скачать robots.txt с соблюдением задержки между запросами."""
        await self.rate_limiter.acquire(self.semaphores.get_domain(url))
        async with self._get_session().get(url) as response:
            return response.status, await response.text(errors="replace")

    def _slow_down(self, domain: str) -> None:
        """Сайту плохо: сделать паузу, которая растёт с каждой ошибкой."""
        pause = self.rate_limiter.report_error(domain)
        logger.warning("Пауза %.1f с для %s", pause, domain)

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

    async def crawl(
        self,
        start_urls: list[str],
        max_pages: int = 100,
        same_domain_only: bool = False,
        include_patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
    ) -> dict[str, dict]:
        """Обойти сайты по ссылкам, начиная со start_urls.

        Загружает не более max_pages адресов, считая неудачные. Возвращает
        словарь «адрес -> данные страницы», ошибки лежат в failed_urls.
        """
        self._reset_state(max_pages)
        domains = set()
        for start_url in start_urls:
            url = self.parser.make_absolute(start_url, start_url)
            if url is None:
                self.failed_urls[start_url] = "Некорректный адрес"
                continue
            domains.add(urlparse(url).hostname)
            self._depths[url] = 0
            self.queue.add_url(url)

        url_filter = URLFilter(
            domains if same_domain_only else None,
            include_patterns,
            exclude_patterns,
        )
        workers = (self._worker(url_filter) for _ in range(self.max_concurrent))
        await asyncio.gather(*workers)
        return self.processed_urls

    async def _worker(self, url_filter: URLFilter) -> None:
        """Брать адреса из очереди, пока они не закончатся."""
        while (url := await self.queue.get_next()) is not None:
            self.visited_urls.add(url)
            try:
                page = await self.fetch_and_parse(url)
                error = self.errors.get(url)
                if error is None:
                    self._add_links(page, url_filter)
            except Exception as unexpected:  # одна страница не ломает обход
                logger.exception("Сбой при обработке %s", url)
                error = repr(unexpected)

            if error is None:
                self.processed_urls[url] = page
                self.queue.mark_processed(url)
            else:
                self.failed_urls[url] = error
                self.queue.mark_failed(url, error)
            self._log_progress()

    def _add_links(self, page: dict, url_filter: URLFilter) -> None:
        """Добавить ссылки страницы в очередь, если позволяет глубина."""
        url = page["url"]
        page["depth"] = self._depths[url]
        if page["depth"] == 0 and url_filter.allowed_domains is not None:
            # site.com мог перенаправить на www.site.com: это тот же сайт.
            final_url = self._final_urls.get(url, url)
            url_filter.allowed_domains.add(urlparse(final_url).hostname)

        depth = page["depth"] + 1
        if depth > self.max_depth:
            return
        for link in page["links"]:
            if url_filter.is_allowed(link):
                # К странице могут вести разные пути, берём кратчайший.
                self._depths[link] = min(depth, self._depths.get(link, depth))
                self.queue.add_url(link, priority=-depth)

    def get_stats(self) -> dict[str, float]:
        """Вернуть состояние обхода и скорость в страницах за секунду."""
        stats = self.queue.get_stats()
        elapsed = time.perf_counter() - self._started_at
        stats["pages_per_second"] = stats["processed"] / elapsed if elapsed else 0.0
        stats["blocked"] = len(self.blocked_urls)
        stats.update(self.rate_limiter.get_stats())
        return stats

    def _log_progress(self) -> None:
        stats = self.get_stats()
        progress_logger.info(
            "Обработано: %d | в очереди: %d | ошибок: %d (robots.txt: %d)"
            " | %.1f запр/с | средняя задержка %.2f с",
            stats["processed"],
            stats["queued"],
            stats["failed"],
            stats["blocked"],
            stats["requests_per_second"],
            stats["average_delay"],
        )

    def _reset_state(self, max_pages: int | None = None) -> None:
        """Подготовить чистое состояние для нового обхода."""
        self.visited_urls: set[str] = set()
        self.failed_urls: dict[str, str] = {}
        self.blocked_urls: set[str] = set()  # запрещены в robots.txt
        self.processed_urls: dict[str, dict] = {}
        self.queue = CrawlerQueue(max_urls=max_pages)
        self._depths: dict[str, int] = {}
        self._started_at = time.perf_counter()

    def _save_error(self, url: str, reason: str) -> None:
        """Запомнить причину ошибки и записать её в лог."""
        self.errors[url] = reason
        logger.warning("Ошибка: %s: %s", url, reason)

    async def close(self) -> None:
        """Закрыть сессию и все её соединения."""
        if self._session is not None:
            await self._session.close()
            self._session = None
