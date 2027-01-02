"""День 3: обход сайтов с ограничением глубины."""

import asyncio
import json
import logging
from collections import Counter
from pathlib import Path

import aiofiles

from crawler import AsyncCrawler

START_URLS = ["https://quotes.toscrape.com", "https://books.toscrape.com"]
RESULT_FILE = Path("output/day3_results.json")


async def save_results(results: dict[str, dict]) -> None:
    """Сохранить все данные страниц в JSON-файл."""
    RESULT_FILE.parent.mkdir(exist_ok=True)
    text = json.dumps(results, ensure_ascii=False, indent=2)
    async with aiofiles.open(RESULT_FILE, "w", encoding="utf-8") as file:
        await file.write(text)


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(message)s",
        datefmt="%H:%M:%S",
    )
    # Оставляем на экране прогресс и ошибки, без строк о каждой загрузке.
    logging.getLogger("crawler").setLevel(logging.WARNING)

    async with AsyncCrawler(max_concurrent=10, max_depth=2) as crawler:
        results = await crawler.crawl(
            start_urls=START_URLS,
            max_pages=50,
            same_domain_only=True,
            exclude_patterns=[r"/login"],
        )
        stats = crawler.get_stats()
        await save_results(results)

    depths = Counter(page["depth"] for page in results.values())
    print("\n--- Итого ---")
    print(f"Обработано: {len(results)} страниц")
    print(f"Ошибок:     {len(crawler.failed_urls)}")
    print(f"Скорость:   {stats['pages_per_second']:.1f} стр/с")
    for depth, count in sorted(depths.items()):
        print(f"Глубина {depth}:  {count} страниц")
    print(f"Данные сохранены в {RESULT_FILE}")


if __name__ == "__main__":
    asyncio.run(main())
