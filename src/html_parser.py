"""Парсер HTML: достаёт из страницы структурированные данные."""

import asyncio
import logging
import logging
from urllib.parse import urldefrag, urljoin, urlparse

from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)


class HTMLParser:
    """Извлекает из HTML ссылки, текст, метаданные и другие данные.

    Если internal_only=True, ссылки на другие сайты отбрасываются.
    """

    def __init__(self, internal_only: bool = False) -> None:
        self.internal_only = internal_only

    def extract_links(self, soup: BeautifulSoup, base_url: str) -> list[str]:
        """Вернуть абсолютные ссылки страницы без повторов."""
        site = urlparse(base_url).hostname
        links = []
        for tag in soup.find_all("a", href=True):
            link = self._make_absolute(base_url, tag["href"])
            if link is None:
                continue
            if self.internal_only and urlparse(link).hostname != site:
                continue
            links.append(link)
        return list(dict.fromkeys(links))  # убираем повторы

    @staticmethod
    def _make_absolute(base_url: str, link: str) -> str | None:
        """Сделать ссылку абсолютной. Для непригодной ссылки вернуть None."""
        try:
            url = urldefrag(urljoin(base_url, link.strip())).url
            parts = urlparse(url)
        except ValueError:  # например, "http://[ошибка"
            logger.warning("Некорректная ссылка на %s: %s", base_url, link)
            return None
        if parts.scheme not in ("http", "https") or not parts.hostname:
            return None  # mailto:, tel:, javascript: и подобное
        if not parts.path:  # site.com и site.com/ это одна страница
            return parts._replace(path="/").geturl()        
        return url

    def extract_text(self, soup: BeautifulSoup, selector: str | None = None) -> str:
        """Вернуть видимый текст страницы или элемента по CSS-селектору."""
        element = soup.select_one(selector) if selector else soup.body or soup
        if element is None:
            return ""
        return element.get_text(separator=" ", strip=True)

    def extract_metadata(self, soup: BeautifulSoup) -> dict:
        """Вернуть title, description и keywords."""
        metadata = {
            "title": soup.title.get_text(strip=True) if soup.title else "",
            "description": "",
            "keywords": "",
        }
        for tag in soup.find_all("meta", attrs={"name": True}):
            name = tag["name"].strip().lower()
            if name in ("description", "keywords"):
                metadata[name] = tag.get("content", "").strip()
        return metadata

    def extract_images(self, soup: BeautifulSoup, base_url: str) -> list[dict]:
        """Вернуть картинки: абсолютный адрес и описание."""
        images = []
        for tag in soup.find_all("img", src=True):
            src = self._make_absolute(base_url, tag["src"])
            if src is not None:
                images.append({"src": src, "alt": tag.get("alt", "")})
        return images

    def extract_headings(self, soup: BeautifulSoup) -> dict[str, list[str]]:
        """Вернуть тексты заголовков h1, h2 и h3."""
        return {
            level: [tag.get_text(" ", strip=True) for tag in soup.find_all(level)]
            for level in ("h1", "h2", "h3")
        }

    def extract_tables(self, soup: BeautifulSoup) -> list[list[list[str]]]:
        """Вернуть таблицы: таблица -> строки -> ячейки."""
        return [
            [
                [cell.get_text(" ", strip=True) for cell in row.find_all(["th", "td"])]
                for row in table.find_all("tr")
            ]
            for table in soup.find_all("table")
        ]

    def extract_lists(self, soup: BeautifulSoup) -> list[dict]:
        """Вернуть списки ul и ol с их пунктами."""
        return [
            {
                "type": tag.name,
                "items": [
                    item.get_text(" ", strip=True)
                    for item in tag.find_all("li", recursive=False)
                ],
            }
            for tag in soup.find_all(["ul", "ol"])
        ]    

    async def parse_html(self, html: str, url: str) -> dict:
        """Разобрать HTML в отдельном потоке, не останавливая загрузки."""
        return await asyncio.to_thread(self._parse, html, url)

    def _parse(self, html: str, url: str) -> dict:
        """Собрать все данные. Что не удалось извлечь, останется пустым."""
        result = {
            "url": url,
            "title": "",
            "text": "",
            "links": [],
            "metadata": {},
            "images": [],
            "headings": {},
            "tables": [],
            "lists": [],
        }
        if not html.strip():
            logger.warning("Пустой HTML: %s", url)
            return result

        try:
            soup = BeautifulSoup(html, "lxml")
        except Exception as error:
            logger.warning("Не удалось разобрать %s: %r", url, error)
            return result

        steps = {
            "metadata": lambda: self.extract_metadata(soup),
            "text": lambda: self.extract_text(soup),
            "links": lambda: self.extract_links(soup, url),
            "images": lambda: self.extract_images(soup, url),
            "headings": lambda: self.extract_headings(soup),
            "tables": lambda: self.extract_tables(soup),
            "lists": lambda: self.extract_lists(soup),
        }
        for name, extract in steps.items():
            try:
                result[name] = extract()
            except Exception as error:  # сбой одного шага не мешает другим
                logger.warning("Не удалось извлечь %s из %s: %r", name, url, error)

        result["title"] = result["metadata"].get("title", "")
        return result    