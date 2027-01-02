"""Тесты HTMLParser и метода AsyncCrawler.fetch_and_parse."""

import logging

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from bs4 import BeautifulSoup

from crawler import AsyncCrawler
from html_parser import HTMLParser

URL = "https://site.com/blog/post"
HTML = """
<html>
<head>
  <title> Мой блог </title>
  <meta name="Description" content="О питоне">
  <meta name="keywords" content="python, asyncio">
  <style>body { color: red }</style>
</head>
<body>
  <h1>Главное</h1><h2>Раз</h2><h2>Два</h2>
  <p id="intro">Привет, <b>мир</b></p>
  <script>var hidden = 1;</script>
  <a href="/about">О нас</a>
  <a href="next">Дальше</a>
  <a href="https://other.com/page#part">Другой сайт</a>
  <img src="/cat.png" alt="Кот"><img src="dog.png">
  <table><tr><th>Имя</th><th>Лет</th></tr><tr><td>Аня</td><td>30</td></tr></table>
  <ul><li>чай</li><li>кофе</li></ul>
  <ol><li>первый</li></ol>
</body>
</html>
"""


def make_soup(html: str) -> BeautifulSoup:
    return BeautifulSoup(html, "lxml")


async def test_valid_html():
    page = await HTMLParser().parse_html(HTML, URL)
    assert page["url"] == URL
    assert page["title"] == "Мой блог"
    assert page["metadata"] == {
        "title": "Мой блог",
        "description": "О питоне",
        "keywords": "python, asyncio",
    }
    assert page["headings"] == {"h1": ["Главное"], "h2": ["Раз", "Два"], "h3": []}
    assert page["images"] == [
        {"src": "https://site.com/cat.png", "alt": "Кот"},
        {"src": "https://site.com/blog/dog.png", "alt": ""},
    ]
    assert page["tables"] == [[["Имя", "Лет"], ["Аня", "30"]]]
    assert page["lists"] == [
        {"type": "ul", "items": ["чай", "кофе"]},
        {"type": "ol", "items": ["первый"]},
    ]


async def test_text_without_scripts_and_styles():
    page = await HTMLParser().parse_html(HTML, URL)
    assert "Привет, мир" in page["text"]
    assert "hidden" not in page["text"]
    assert "color" not in page["text"]


def test_text_by_selector():
    parser, soup = HTMLParser(), make_soup(HTML)
    assert parser.extract_text(soup, "#intro") == "Привет, мир"
    assert parser.extract_text(soup, "#nothing") == ""


@pytest.mark.parametrize(
    "href, expected",
    [
        ("/about", "https://site.com/about"),
        ("next", "https://site.com/blog/next"),
        ("../up", "https://site.com/up"),
        ("?page=2", "https://site.com/blog/post?page=2"),
        ("//cdn.com/x", "https://cdn.com/x"),
        ("https://other.com/a#part", "https://other.com/a"),
        ("https://other.com", "https://other.com/"),
        ("https://other.com?q=1", "https://other.com/?q=1"),
    ],
)
def test_relative_links_become_absolute(href, expected):
    soup = make_soup(f'<a href="{href}">ссылка</a>')
    assert HTMLParser().extract_links(soup, URL) == [expected]


@pytest.mark.parametrize(
    "href", ["mailto:a@b.com", "tel:123", "javascript:void(0)", "http://", "http://[bad"]
)
def test_bad_links_are_skipped(href):
    soup = make_soup(f'<a href="{href}">плохая</a><a href="/good">хорошая</a>')
    assert HTMLParser().extract_links(soup, URL) == ["https://site.com/good"]


def test_duplicate_links_are_removed():
    soup = make_soup('<a href="/a">1</a><a href="/a#x">2</a>')
    assert HTMLParser().extract_links(soup, URL) == ["https://site.com/a"]


def test_internal_only():
    links = HTMLParser(internal_only=True).extract_links(make_soup(HTML), URL)
    assert links == ["https://site.com/about", "https://site.com/blog/next"]


async def test_broken_html():
    html = "<title>Битая</title><h1>Привет<p>текст <a href='/a'>ссылка<div></span>"
    page = await HTMLParser().parse_html(html, URL)
    assert page["title"] == "Битая"
    assert page["links"] == ["https://site.com/a"]
    assert "текст" in page["text"]


@pytest.mark.parametrize("html", ["", "   ", "просто текст", "<<<>>>", "<!-- -->"])
async def test_strange_html_does_not_crash(html):
    page = await HTMLParser().parse_html(html, URL)
    assert page["links"] == []


async def test_partial_result(monkeypatch, caplog):
    def broken(soup):
        raise RuntimeError("сбой")

    parser = HTMLParser()
    monkeypatch.setattr(parser, "extract_tables", broken)
    with caplog.at_level(logging.WARNING):
        page = await parser.parse_html(HTML, URL)
    assert page["tables"] == []  # этот шаг сломан
    assert page["title"] == "Мой блог"  # остальные сработали
    assert "Не удалось извлечь tables" in caplog.text


@pytest.fixture
async def site():
    """Сайт со страницей и перенаправлением на неё."""

    async def page(request: web.Request) -> web.Response:
        return web.Response(text=HTML, content_type="text/html")

    async def old(request: web.Request) -> web.Response:
        raise web.HTTPFound("/blog/post")

    app = web.Application()
    app.router.add_get("/blog/post", page)
    app.router.add_get("/old", old)
    async with TestServer(app) as server:
        yield server


async def test_fetch_and_parse(site):
    url = str(site.make_url("/blog/post"))
    async with AsyncCrawler() as crawler:
        page = await crawler.fetch_and_parse(url)
    assert page["url"] == url
    assert page["title"] == "Мой блог"
    assert str(site.make_url("/about")) in page["links"]


async def test_links_after_redirect(site):
    url = str(site.make_url("/old"))
    async with AsyncCrawler() as crawler:
        page = await crawler.fetch_and_parse(url)
    assert page["url"] == url
    assert str(site.make_url("/blog/next")) in page["links"]


async def test_fetch_and_parse_error(site):
    url = str(site.make_url("/none"))
    async with AsyncCrawler() as crawler:
        page = await crawler.fetch_and_parse(url)
        assert crawler.errors[url] == "HTTP 404"
    assert page["url"] == url
    assert page["links"] == []
