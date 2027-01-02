"""День 2: загрузка страниц и извлечение данных."""

import asyncio
import json
import logging

from crawler import AsyncCrawler

URLS = [
    "https://example.com",
    "https://www.python.org",
    "https://quotes.toscrape.com",
    "https://books.toscrape.com",
    "https://example.com/no-such-page",  # страницы нет
]


def make_summary(page: dict) -> dict:
    """Оставить от страницы короткую сводку для вывода на экран."""
    return {
        "url": page["url"],
        "title": page["title"],
        "text_length": len(page["text"]),
        "links_count": len(page["links"]),
        "links": page["links"][:3],
        "images_count": len(page["images"]),
        "headings": page["headings"].get("h1", []),
        "tables_count": len(page["tables"]),
        "lists_count": len(page["lists"]),
    }


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    async with AsyncCrawler(max_concurrent=5) as crawler:
        pages = await asyncio.gather(*(crawler.fetch_and_parse(url) for url in URLS))

        for page in pages:
            print()
            if page["url"] in crawler.errors:
                print(f"{page['url']}: ОШИБКА, {crawler.errors[page['url']]}")
            else:
                print(json.dumps(make_summary(page), ensure_ascii=False, indent=2))

        print("\n--- Итого ---")
        print(f"Страниц загружено: {len(URLS) - len(crawler.errors)} из {len(URLS)}")
        print(f"Ссылок найдено:    {sum(len(page['links']) for page in pages)}")
        print(f"Длина текста:      {sum(len(page['text']) for page in pages)} символов")


if __name__ == "__main__":
    asyncio.run(main())
