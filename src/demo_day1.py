"""День 1: сравнение последовательной и параллельной загрузки."""

import asyncio
import logging
import time

from crawler import AsyncCrawler

URLS = [
    "https://example.com",
    "https://www.python.org",
    "https://httpbin.org/delay/1",
    "https://httpbin.org/delay/2",
    "https://httpbin.org/delay/3",
    "https://httpbin.org/status/404",  # страницы нет
    "https://no-such-site.invalid",  # сайта нет
]


async def load_sequentially(urls: list[str]) -> float:
    """Загрузить страницы по одной и вернуть затраченное время."""
    async with AsyncCrawler() as crawler:
        start = time.perf_counter()
        for url in urls:
            await crawler.fetch_url(url)
        return time.perf_counter() - start


async def load_concurrently(urls: list[str]) -> float:
    """Загрузить страницы вместе, вывести статусы и вернуть время."""
    async with AsyncCrawler(max_concurrent=5) as crawler:
        start = time.perf_counter()
        results = await crawler.fetch_urls(urls)
        elapsed = time.perf_counter() - start

        print("\nСтатус каждого запроса:")
        for url in urls:
            if url in results:
                print(f"  [OK]     {url}: {len(results[url])} символов")
            else:
                print(f"  [ОШИБКА] {url}: {crawler.errors[url]}")
        print(f"Загружено {len(results)} из {len(urls)} страниц")
        return elapsed


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    print("--- Последовательная загрузка ---")
    sequential = await load_sequentially(URLS)

    print("\n--- Параллельная загрузка ---")
    concurrent = await load_concurrently(URLS)

    print(f"\nПоследовательно: {sequential:.2f} с")
    print(f"Параллельно:     {concurrent:.2f} с")
    print(f"Ускорение:       в {sequential / concurrent:.1f} раза")


if __name__ == "__main__":
    asyncio.run(main())
