
import os
import re
import trio
import httpx

from pathlib import Path
from urllib.parse import urlsplit, urlunsplit, unquote

# Configuration
URL_FILE = "urls.txt"
OUTPUT_DIR = Path("downloads")
CONCURRENCY = 20
RETRIES = 3

FAILED_FILE = "failed.txt"
DOMAIN = "grandtheftgta.com"

# Browser identity (adjust to match your Chrome version).
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/149.0.0.0 Safari/537.36"
    ),
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;"
        "q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8"
    ),
    "Accept-Language": "en-US,en;q=0.9",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "Upgrade-Insecure-Requests": "1",
}

OUTPUT_DIR.mkdir(exist_ok=True)


def load_urls():
    """Load URLs, remove query strings and deduplicate."""
    unique = {}
    
    with open(URL_FILE, "r", encoding="utf-8") as f:
        for line in f:
            raw = line.strip()

            if not raw:
                continue

            parsed = urlsplit(raw)

            if parsed.scheme not in ("http", "https") or not parsed.netloc:
                continue

            # Ignore query strings and fragments.
            clean = urlunsplit((
                parsed.scheme,
                parsed.netloc,
                parsed.path,
                "",
                ""
            ))

            unique.setdefault(clean, clean)

    return list(unique.values())


def get_output_path(url):
    """Convert URL into a safe local file path."""
    parsed = urlsplit(url)

    host = parsed.netloc.replace(":", "_")
    path = unquote(parsed.path).lstrip("/")

    if not path or path.endswith("/"):
        path += "index.html"

    parts = Path(path).parts

    # Prevent path traversal.
    if any(part in ("..", ".") for part in parts):
        raise ValueError("Unsafe URL path")

    return OUTPUT_DIR / host / Path(*parts)



async def download(client, url, limiter, stats):
    async with limiter:
        try:
            output = get_output_path(url)

            if output.exists():
                stats["skipped"] += 1
                print(f"[SKIP] {url}")
                return

            output.parent.mkdir(parents=True, exist_ok=True)

            for attempt in range(1, RETRIES + 1):
                temp_file = output.with_name(output.name + ".part")

                try:
                    async with client.stream("GET", url) as response:
                        response.raise_for_status()

                        with open(temp_file, "wb") as f:
                            async for chunk in response.aiter_bytes(65536):
                                f.write(chunk)

                    os.replace(temp_file, output)

                    stats["downloaded"] += 1
                    print(f"[OK] {url}")
                    return

                except (httpx.HTTPError, OSError) as e:
                    if temp_file.exists():
                        temp_file.unlink()

                    if attempt == RETRIES:
                        stats["failed"] += 1
                        print(f"[FAILED] {url}: {e}")

                        with open(FAILED_FILE, "a", encoding="utf-8") as f:
                            f.write(url + "\n")

                    else:
                        print(f"[RETRY {attempt}/{RETRIES}] {url}: {e}")
                        await trio.sleep(attempt * 2)

        except Exception as e:
            stats["failed"] += 1
            print(f"[ERROR] {url}: {e}")

            with open(FAILED_FILE, "a", encoding="utf-8") as f:
                f.write(url + "\n")



async def main():
    urls = load_urls()

    if not urls:
        print("No valid URLs found.")
        return

    print(f"Unique URLs: {len(urls)}")
    print(f"Concurrency: {CONCURRENCY}")
    print("-" * 60)

    stats = {
        "downloaded": 0,
        "skipped": 0,
        "failed": 0,
    }

    limiter = trio.CapacityLimiter(CONCURRENCY)

    timeout = httpx.Timeout(
        60.0,
        connect=20.0
    )

    async with httpx.AsyncClient(
        headers=HEADERS,
        timeout=timeout,
        follow_redirects=True,
        http2=True,
    ) as client:

        async with trio.open_nursery() as nursery:
            for url in urls:
                nursery.start_soon(
                    download,
                    client,
                    url,
                    limiter,
                    stats,
                )

    print("\n" + "=" * 60)
    print("DOWNLOAD COMPLETE")
    print("=" * 60)
    print(f"Total URLs:  {len(urls)}")
    print(f"Downloaded:  {stats['downloaded']}")
    print(f"Skipped:     {stats['skipped']}")
    print(f"Failed:      {stats['failed']}")
    print(f"Output:      {OUTPUT_DIR.resolve()}")


if __name__ == "__main__":
    trio.run(main)
