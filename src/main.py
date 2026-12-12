import asyncio
import json
import logging
import time

from crawler.async_crawler import AsyncCrawler

DEMO_URLS = [
    "https://example.com",
    "https://httpbin.org/html",
    "https://httpbin.org/delay/1",
    "https://httpbin.org/delay/2",
    "https://httpbin.org/status/200",
    "https://httpbin.org/status/404",
]

PARSE_DEMO_URLS = [
    "https://example.com",
    "https://httpbin.org/html",
    "https://httpbin.org/links/5/0",
]


async def run_sequential(urls: list[str]) -> tuple[dict[str, str], float]:
    start = time.perf_counter()
    results = {}
    async with AsyncCrawler(max_concurrent=1, connect_timeout=5.0, read_timeout=10.0) as crawler:
        for url in urls:
            content = await crawler.fetch_url(url)
            if content is not None:
                results[url] = content
    return results, time.perf_counter() - start


async def run_concurrent(urls: list[str], max_concurrent: int = 5) -> tuple[dict[str, str], float]:
    start = time.perf_counter()
    async with AsyncCrawler(max_concurrent=max_concurrent, connect_timeout=5.0, read_timeout=10.0) as crawler:
        results = await crawler.fetch_urls(urls)
    return results, time.perf_counter() - start


async def run_parse_demo(urls: list[str], max_concurrent: int = 5) -> list[dict]:
    summaries = []
    async with AsyncCrawler(max_concurrent=max_concurrent, connect_timeout=5.0, read_timeout=10.0) as crawler:
        parsed_pages = await asyncio.gather(*(crawler.fetch_and_parse(url) for url in urls))
    for page in parsed_pages:
        if page is None:
            continue
        summaries.append({
            "url": page["url"],
            "title": page["title"],
            "text_length": len(page["text"]),
            "links_count": len(page["links"]),
            "links": page["links"][:5],
            "images_count": len(page["images"]),
            "headings": page["headings"],
        })
    return summaries


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    concurrent_results, concurrent_time = await run_concurrent(DEMO_URLS, max_concurrent=5)
    sequential_results, sequential_time = await run_sequential(DEMO_URLS)

    print("\nStatus per URL (concurrent run):")
    for url in DEMO_URLS:
        if url in concurrent_results:
            print(f"  OK     {url} ({len(concurrent_results[url])} chars)")
        else:
            print(f"  FAILED {url}")

    print(f"\nLoaded: {len(concurrent_results)}/{len(DEMO_URLS)} pages")
    print(f"Concurrent time: {concurrent_time:.2f}s (loaded {len(concurrent_results)})")
    print(f"Sequential time: {sequential_time:.2f}s (loaded {len(sequential_results)})")
    if concurrent_time > 0:
        print(f"Speedup: {sequential_time / concurrent_time:.2f}x")

    print("\nParsed pages summary:")
    summaries = await run_parse_demo(PARSE_DEMO_URLS)
    print(json.dumps(summaries, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
