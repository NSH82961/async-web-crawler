"""День 4: вежливый обход с robots.txt и ограничением скорости."""

import asyncio
import logging

from crawler import AsyncCrawler

START_URLS = [
    "https://httpbin.org/links/5/0",  # страница со ссылками
    "https://httpbin.org/deny",  # запрещена в robots.txt
    "https://quotes.toscrape.com",
]


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(message)s",
        datefmt="%H:%M:%S",
    )

    async with AsyncCrawler(
        max_concurrent=5,
        max_depth=1,
        requests_per_second=2.0,  # не чаще 2 запросов в секунду на сайт
        respect_robots=True,
        min_delay=0.5,  # минимум 0.5 с между запросами к сайту
        jitter=0.3,  # и случайная добавка до 0.3 с
        user_agent="MyBot/1.0",
    ) as crawler:
        results = await crawler.crawl(START_URLS, max_pages=15, same_domain_only=True)
        stats = crawler.get_stats()

        print("\n--- Правила robots.txt ---")
        for url in ("https://httpbin.org", "https://quotes.toscrape.com"):
            print(f"{url}: {await crawler.robots.fetch_robots(url) or 'разрешено всё'}")

    print("\n--- Заблокировано ---")
    for url in crawler.blocked_urls:
        print(f"{url}: {crawler.failed_urls[url]}")

    print("\n--- Итого ---")
    print(f"Обработано:        {len(results)} страниц")
    print(f"Ошибок:            {stats['failed']}, из них robots.txt: {stats['blocked']}")
    print(f"Скорость:          {stats['requests_per_second']:.1f} запросов в секунду")
    print(f"Средняя задержка:  {stats['average_delay']:.2f} с между запросами к сайту")


if __name__ == "__main__":
    asyncio.run(main())
