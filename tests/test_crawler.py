"""Тесты AsyncCrawler. Работают с локальным сервером, интернет не нужен."""

import asyncio
import logging
import time

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer, unused_port

from crawler import AsyncCrawler

DELAY = 0.2  # задержка "медленной" страницы, секунды
LOAD = web.AppKey("load", dict)


@pytest.fixture
async def site():
    """Маленький сайт, который считает одновременные запросы."""
    load = {"now": 0, "max": 0}

    async def ok(request: web.Request) -> web.Response:
        return web.Response(text="Привет")

    async def slow(request: web.Request) -> web.Response:
        load["now"] += 1
        load["max"] = max(load["max"], load["now"])
        await asyncio.sleep(DELAY)
        load["now"] -= 1
        return web.Response(text="медленно")

    async def broken(request: web.Request) -> web.Response:
        return web.Response(status=500)

    app = web.Application()
    app.router.add_get("/ok", ok)
    app.router.add_get("/slow/{number}", slow)
    app.router.add_get("/broken", broken)
    app[LOAD] = load

    async with TestServer(app) as server:
        yield server


async def test_valid_url(site):
    url = str(site.make_url("/ok"))
    async with AsyncCrawler() as crawler:
        assert await crawler.fetch_url(url) == "Привет"
        assert crawler.errors == {}


@pytest.mark.parametrize("path, reason", [("/none", "HTTP 404"), ("/broken", "HTTP 500")])
async def test_http_errors(site, path, reason):
    url = str(site.make_url(path))
    async with AsyncCrawler() as crawler:
        assert await crawler.fetch_url(url) == ""
        assert crawler.errors[url] == reason


async def test_unavailable_server():
    url = f"http://127.0.0.1:{unused_port()}"  # на этом порту никого нет
    async with AsyncCrawler() as crawler:
        assert await crawler.fetch_url(url) == ""
        assert "Сетевая ошибка" in crawler.errors[url]


async def test_invalid_url():
    async with AsyncCrawler() as crawler:
        assert await crawler.fetch_url("это не адрес") == ""
        assert "это не адрес" in crawler.errors


async def test_timeout(site):
    url = str(site.make_url("/slow/1"))
    async with AsyncCrawler(read_timeout=DELAY / 4) as crawler:
        assert await crawler.fetch_url(url) == ""
        assert crawler.errors[url] == "Таймаут"


async def test_one_error_does_not_break_others(site):
    good, bad = str(site.make_url("/ok")), str(site.make_url("/none"))
    async with AsyncCrawler() as crawler:
        assert await crawler.fetch_urls([bad, good]) == {good: "Привет"}
        assert list(crawler.errors) == [bad]


async def test_concurrent_is_faster(site):
    urls = [str(site.make_url(f"/slow/{i}")) for i in range(5)]
    async with AsyncCrawler() as crawler:
        start = time.perf_counter()
        for url in urls:
            await crawler.fetch_url(url)
        sequential = time.perf_counter() - start

        start = time.perf_counter()
        await crawler.fetch_urls(urls)
        concurrent = time.perf_counter() - start

    assert concurrent < sequential / 2


async def test_concurrency_limit(site):
    urls = [str(site.make_url(f"/slow/{i}")) for i in range(6)]
    async with AsyncCrawler(max_concurrent=2) as crawler:
        await crawler.fetch_urls(urls)
    assert site.app[LOAD]["max"] == 2


async def test_close_session(site):
    crawler = AsyncCrawler()
    await crawler.fetch_url(str(site.make_url("/ok")))
    session = crawler._session
    await crawler.close()
    assert session.closed
    await crawler.close()  # повторное закрытие безопасно


async def test_logging(site, caplog):
    caplog.set_level(logging.INFO)
    good, bad = str(site.make_url("/ok")), str(site.make_url("/none"))
    async with AsyncCrawler() as crawler:
        await crawler.fetch_urls([good, bad])
    assert f"Начало загрузки: {good}" in caplog.text
    assert f"Успешно: {good}" in caplog.text
    assert f"Ошибка: {bad}: HTTP 404" in caplog.text
