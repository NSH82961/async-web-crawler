"""Тесты очереди, семафоров, фильтра и обхода сайта."""

import asyncio
import logging

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from crawler import AsyncCrawler
from crawler_queue import CrawlerQueue
from semaphore_manager import SemaphoreManager
from url_filter import URLFilter

# Карта сайта: страница -> ссылки на ней.
PAGES = {
    "/": ["/a", "/b", "/a#part", "/missing"],
    "/a": ["/", "/a1", "/private/x"],
    "/b": ["/a", "/a1", "https://other.invalid/"],
    "/a1": ["/deep"],
    "/deep": [],
    "/private/x": [],
}


@pytest.fixture
async def site():
    """Сайт из PAGES, который запоминает все запросы."""
    requests = []

    async def handler(request: web.Request) -> web.Response:
        requests.append(request.path)
        if request.path not in PAGES:
            raise web.HTTPNotFound()
        links = "".join(f'<a href="{link}">x</a>' for link in PAGES[request.path])
        return web.Response(text=f"<body>{links}</body>", content_type="text/html")

    app = web.Application()
    app.router.add_get("/{path:.*}", handler)
    async with TestServer(app) as server:
        server.requests = requests
        yield server


def get_paths(site, urls) -> set[str]:
    """Убрать из адресов имя сайта, чтобы их было легко сравнивать."""
    return {url.removeprefix(str(site.make_url("/"))[:-1]) for url in urls}


# --- Очередь ---


async def test_queue_priority():
    queue = CrawlerQueue()
    queue.add_url("обычный 1")
    queue.add_url("обычный 2")
    queue.add_url("срочный", priority=10)
    queue.add_url("неважный", priority=-5)
    order = [await queue.get_next() for _ in range(4)]
    assert order == ["срочный", "обычный 1", "обычный 2", "неважный"]


async def test_queue_ignores_duplicates():
    queue = CrawlerQueue()
    assert queue.add_url("a") is True
    assert queue.add_url("a", priority=5) is False
    assert await queue.get_next() == "a"
    queue.mark_processed("a")
    assert queue.add_url("a") is False
    assert await queue.get_next() is None


async def test_queue_stats():
    queue = CrawlerQueue()
    for url in "abcd":
        queue.add_url(url)
    for _ in range(3):
        await queue.get_next()
    queue.mark_processed("a")
    queue.mark_failed("b", "HTTP 404")
    assert queue.get_stats() == {
        "queued": 1,
        "in_progress": 1,
        "processed": 1,
        "failed": 1,
    }
    assert queue.failed == {"b": "HTTP 404"}


async def test_queue_waits_for_pages_in_progress():
    queue = CrawlerQueue()
    queue.add_url("a")
    await queue.get_next()
    waiting = asyncio.create_task(queue.get_next())
    await asyncio.sleep(0.01)
    assert not waiting.done()  # "a" ещё в работе, там могут быть ссылки
    queue.add_url("b")
    queue.mark_processed("a")
    assert await asyncio.wait_for(waiting, 1) == "b"


async def test_queue_wakes_everyone_at_the_end():
    queue = CrawlerQueue()
    queue.add_url("a")
    await queue.get_next()
    waiting = [asyncio.create_task(queue.get_next()) for _ in range(3)]
    await asyncio.sleep(0.01)
    queue.mark_processed("a")
    assert await asyncio.wait_for(asyncio.gather(*waiting), 1) == [None] * 3


# --- Семафоры ---


async def test_semaphores_limit_total_and_domain():
    manager = SemaphoreManager(max_concurrent=3, max_per_domain=2)
    max_total = max_domain = 0

    async def work(url: str) -> None:
        nonlocal max_total, max_domain
        async with manager.limit(url):
            stats = manager.get_stats()
            max_total = max(max_total, stats["active"])
            max_domain = max(max_domain, *stats["by_domain"].values())
            await asyncio.sleep(0.01)

    urls = [f"https://{site}.com/{i}" for site in "abc" for i in range(4)]
    await asyncio.gather(*(work(url) for url in urls))
    assert max_total == 3
    assert max_domain == 2
    assert manager.get_stats() == {"active": 0, "by_domain": {}}


# --- Фильтр ---


@pytest.mark.parametrize(
    "url, expected",
    [
        ("https://site.com/blog/1", True),
        ("https://site.com/shop/1", False),  # нет во включённых
        ("https://site.com/blog/1.pdf", False),  # исключён
        ("https://other.com/blog/1", False),  # другой сайт
    ],
)
def test_url_filter(url, expected):
    url_filter = URLFilter({"site.com"}, [r"/blog/"], [r"\.pdf$"])
    assert url_filter.is_allowed(url) is expected


def test_empty_filter_allows_everything():
    assert URLFilter().is_allowed("https://any.com/page")


# --- Обход сайта ---


@pytest.mark.parametrize(
    "max_depth, expected",
    [
        (0, {"/"}),
        (1, {"/", "/a", "/b"}),
        (2, {"/", "/a", "/b", "/a1", "/private/x"}),
        (3, {"/", "/a", "/b", "/a1", "/private/x", "/deep"}),
    ],
)
async def test_max_depth(site, max_depth, expected):
    async with AsyncCrawler(max_depth=max_depth) as crawler:
        results = await crawler.crawl([str(site.make_url("/"))], same_domain_only=True)
    assert get_paths(site, results) == expected
    assert max(page["depth"] for page in results.values()) == max_depth


async def test_every_page_is_loaded_once(site):
    async with AsyncCrawler(max_depth=5) as crawler:
        # Один и тот же адрес, со слешем и без него.
        start = str(site.make_url("/"))
        await crawler.crawl([start, start.rstrip("/")], same_domain_only=True)
    assert len(site.requests) == len(set(site.requests))
    assert get_paths(site, crawler.visited_urls) == set(site.requests)


async def test_failed_urls(site):
    async with AsyncCrawler() as crawler:
        results = await crawler.crawl(
            [str(site.make_url("/")), "не адрес"], same_domain_only=True
        )
    missing = str(site.make_url("/missing"))
    assert crawler.failed_urls == {missing: "HTTP 404", "не адрес": "Некорректный адрес"}
    assert missing not in results


async def test_max_pages(site):
    async with AsyncCrawler(max_depth=5) as crawler:
        await crawler.crawl([str(site.make_url("/"))], max_pages=3, same_domain_only=True)
    assert len(site.requests) == 3


async def test_crawl_patterns(site):
    async with AsyncCrawler(max_depth=5) as crawler:
        results = await crawler.crawl(
            [str(site.make_url("/"))],
            same_domain_only=True,
            include_patterns=[r"/a", r"/private"],
            exclude_patterns=[r"/private"],
        )
    assert get_paths(site, results) == {"/", "/a", "/a1"}


async def test_redirect_to_another_host(site):
    """Стартовый адрес localhost перенаправляет на 127.0.0.1."""
    home = str(site.make_url("/"))

    async def redirect(request: web.Request) -> web.Response:
        raise web.HTTPFound(home)

    app = web.Application()
    app.router.add_get("/", redirect)
    async with TestServer(app, host="localhost") as other:
        start = f"http://localhost:{other.port}/"
        async with AsyncCrawler(max_depth=1) as crawler:
            results = await crawler.crawl([start], same_domain_only=True)
    assert f"{home}a" in results


async def test_unexpected_error_does_not_stop_crawl(site, monkeypatch):
    async with AsyncCrawler() as crawler:
        original = crawler.fetch_and_parse

        async def broken(url: str) -> dict:
            if url.endswith("/a"):
                raise RuntimeError("сбой")
            return await original(url)

        monkeypatch.setattr(crawler, "fetch_and_parse", broken)
        crawl = crawler.crawl([str(site.make_url("/"))], same_domain_only=True)
        results = await asyncio.wait_for(crawl, 5)
    assert "сбой" in crawler.failed_urls[str(site.make_url("/a"))]
    assert str(site.make_url("/b")) in results


async def test_progress_and_second_crawl(site, caplog):
    caplog.set_level(logging.INFO)
    async with AsyncCrawler(max_depth=1) as crawler:
        first = await crawler.crawl([str(site.make_url("/"))], same_domain_only=True)
        stats = crawler.get_stats()
        second = await crawler.crawl([str(site.make_url("/deep"))])
    assert (stats["processed"], stats["failed"], stats["queued"]) == (3, 1, 0)
    assert stats["pages_per_second"] > 0
    assert "Обработано: 3 | в очереди: 0 | ошибок: 1" in caplog.text
    assert len(first) == 3 and len(second) == 1  # обходы не смешиваются
