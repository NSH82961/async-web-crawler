"""Тесты ограничения скорости и robots.txt."""

import asyncio
import time

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from crawler import AsyncCrawler
from rate_limiter import RateLimiter
from robots_parser import RobotsParser

ROBOTS = """
# Пример robots.txt
User-agent: *
Disallow: /private
Allow: /private/open
Disallow: /*.pdf$
Crawl-delay: 2

User-agent: GoodBot
User-agent: NiceBot
Disallow:

User-agent: BadBot
Disallow: /
"""


async def measure(limiter: RateLimiter, domains: list[str]) -> float:
    """Запросить разрешения одновременно и вернуть затраченное время."""
    start = time.monotonic()
    await asyncio.gather(*(limiter.acquire(domain) for domain in domains))
    return time.monotonic() - start


# --- RateLimiter ---


async def test_one_domain_is_limited():
    elapsed = await measure(RateLimiter(requests_per_second=10), ["a.com"] * 4)
    assert 0.3 <= elapsed < 0.6  # 4 запроса, между ними 3 паузы по 0.1 с


async def test_domains_do_not_wait_for_each_other():
    elapsed = await measure(RateLimiter(requests_per_second=10), ["a.com", "b.com", "c.com"])
    assert elapsed < 0.05


async def test_global_limit():
    limiter = RateLimiter(requests_per_second=10, per_domain=False)
    elapsed = await measure(limiter, ["a.com", "b.com", "c.com"])
    assert 0.2 <= elapsed < 0.4


async def test_min_delay_wins_if_it_is_longer():
    limiter = RateLimiter(requests_per_second=100, min_delay=0.1)
    assert await measure(limiter, ["a.com"] * 3) >= 0.2


async def test_jitter(monkeypatch):
    monkeypatch.setattr("rate_limiter.random.uniform", lambda low, high: high)
    limiter = RateLimiter(requests_per_second=10, jitter=0.1)
    assert await measure(limiter, ["a.com"] * 2) >= 0.2


async def test_site_delay():
    limiter = RateLimiter(requests_per_second=100)
    limiter.set_delay("a.com", 0.2)
    assert await measure(limiter, ["a.com"] * 2) >= 0.2
    assert await measure(limiter, ["b.com"] * 2) < 0.1


async def test_backoff_grows_and_resets():
    limiter = RateLimiter(backoff_base=1, backoff_max=5)
    assert [limiter.report_error("a.com") for _ in range(4)] == [1, 2, 4, 5]
    assert limiter.report_error("b.com") == 1  # у другого сайта свой счёт
    limiter.report_success("a.com")
    assert limiter.report_error("a.com") == 1


async def test_backoff_delays_request():
    limiter = RateLimiter(requests_per_second=100, backoff_base=0.2)
    limiter.report_error("a.com")
    assert await measure(limiter, ["a.com"]) >= 0.19


async def test_limiter_stats():
    limiter = RateLimiter(requests_per_second=10)
    await measure(limiter, ["a.com"] * 4)
    stats = limiter.get_stats()
    assert stats["average_delay"] == pytest.approx(0.1, abs=0.05)
    assert stats["requests_per_second"] == pytest.approx(10, abs=4)


def test_wrong_speed():
    with pytest.raises(ValueError):
        RateLimiter(requests_per_second=0)


# --- RobotsParser ---


async def make_robots(status: int = 200, text: str = ROBOTS) -> RobotsParser:
    async def download(url: str) -> tuple[int, str]:
        return status, text

    robots = RobotsParser(download)
    await robots.fetch_robots("https://site.com/any/page")
    return robots


@pytest.mark.parametrize(
    "path, agent, expected",
    [
        ("/", "*", True),
        ("/private", "*", False),
        ("/private/secret", "MyBot/1.0", False),
        ("/private/open/1", "*", True),  # более длинное правило сильнее
        ("/files/book.pdf", "*", False),
        ("/files/book.pdf?page=2", "*", True),  # $ означает конец адреса
        ("/private", "GoodBot/2.0", True),  # пустой Disallow
        ("/private", "nicebot", True),  # вторая строка User-agent
        ("/", "BadBot", False),
    ],
)
async def test_can_fetch(path, agent, expected):
    robots = await make_robots()
    assert robots.can_fetch(f"https://site.com{path}", agent) is expected


async def test_crawl_delay():
    robots = await make_robots()
    assert robots.get_crawl_delay() == 2
    assert robots.get_crawl_delay("MyBot/1.0", "https://site.com/") == 2
    assert robots.get_crawl_delay("GoodBot", "https://site.com/") == 0
    assert robots.get_crawl_delay("*", "https://unknown.com/") == 0


@pytest.mark.parametrize("status, expected", [(404, True), (403, True), (503, False)])
async def test_robots_status(status, expected):
    robots = await make_robots(status, "ошибка")
    assert robots.can_fetch("https://site.com/page") is expected


@pytest.mark.parametrize("text", ["", "<html>не robots</html>", "Disallow: /", ":::\n\0"])
async def test_strange_robots(text):
    robots = await make_robots(text=text)
    assert robots.can_fetch("https://site.com/page")


async def test_robots_network_error():
    async def download(url: str) -> tuple[int, str]:
        raise aiohttp.ClientError("нет связи")

    assert await RobotsParser(download).fetch_robots("https://site.com") == {}


async def test_robots_cache():
    loaded = []

    async def download(url: str) -> tuple[int, str]:
        loaded.append(url)
        await asyncio.sleep(0.01)
        return 200, ROBOTS

    robots = RobotsParser(download)
    urls = ["https://a.com/1", "https://a.com/2", "https://b.com/1"]
    await asyncio.gather(*(robots.fetch_robots(url) for url in urls))
    assert sorted(loaded) == ["https://a.com/robots.txt", "https://b.com/robots.txt"]


# --- Вместе с AsyncCrawler ---


@pytest.fixture
async def site():
    """Сайт с robots.txt, который запоминает время и имя робота."""
    requests = []

    async def handler(request: web.Request) -> web.Response:
        requests.append((request.path, time.monotonic(), request.headers["User-Agent"]))
        if request.path == "/robots.txt":
            return web.Response(text="User-agent: *\nDisallow: /secret\nCrawl-delay: 0.2")
        if request.path == "/broken":
            return web.Response(status=503)
        links = '<a href="/a">a</a><a href="/secret">s</a>'
        return web.Response(text=links, content_type="text/html")

    app = web.Application()
    app.router.add_get("/{path:.*}", handler)
    async with TestServer(app) as server:
        server.requests = requests
        yield server


async def test_crawler_respects_robots(site):
    async with AsyncCrawler(respect_robots=True, user_agent="MyBot/1.0") as crawler:
        results = await crawler.crawl([str(site.make_url("/"))], same_domain_only=True)
    secret = str(site.make_url("/secret"))
    paths = [path for path, _, _ in site.requests]
    assert sorted(paths) == ["/", "/a", "/robots.txt"]  # /secret не запрашивали
    assert crawler.blocked_urls == {secret}
    assert crawler.failed_urls == {secret: "Запрещено robots.txt"}
    assert crawler.get_stats()["blocked"] == 1
    assert len(results) == 2
    assert {agent for _, _, agent in site.requests} == {"MyBot/1.0"}


async def test_crawler_uses_crawl_delay(site):
    urls = [str(site.make_url(f"/{number}")) for number in range(3)]
    async with AsyncCrawler(respect_robots=True) as crawler:
        await crawler.fetch_urls(urls)
    times = [moment for _, moment, _ in site.requests]
    gaps = [later - earlier for earlier, later in zip(times, times[1:])]
    assert len(gaps) == 3  # robots.txt и три страницы
    assert min(gaps) >= 0.17


async def test_robots_can_be_turned_off(site):
    async with AsyncCrawler() as crawler:
        await crawler.fetch_url(str(site.make_url("/secret")))
    assert [path for path, _, _ in site.requests] == ["/secret"]


async def test_crawler_slows_down_after_server_error(site):
    async with AsyncCrawler() as crawler:
        crawler.rate_limiter.backoff_base = 0.3
        await crawler.fetch_url(str(site.make_url("/broken")))
        await crawler.fetch_url(str(site.make_url("/a")))
    (_, first, _), (_, second, _) = site.requests
    assert second - first >= 0.28
