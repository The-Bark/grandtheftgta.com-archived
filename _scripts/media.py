
import os
import trio
import httpx
from tqdm import tqdm

BASE = "https://media.grandtheftgta.com"
SEGMENT_SIZE = 50331648
CONNECTIONS = 16
CHUNK_SIZE = 1024 * 1024
RETRIES = 4

MEDIA = "media"
os.makedirs(MEDIA, exist_ok=True)

FILMS = {
    "downloading-2160.mp4": ("/video/f7f1a6ee7067755f/downloading-2160.mp4", 152653793),
    "downloading-720.mp4": ("/video/a317a0825c534e78/downloading-720.mp4", 25731812),
    "downloading-portrait-1280.mp4": ("/video/76450b516bd25573/downloading-portrait-1280.mp4", 30783357),
    "downloading-portrait-1920.mp4": ("/video/361b39cb862f23d7/downloading-portrait-1920.mp4", 64740737),
    "downloading.mp4": ("/video/f3fc1c95fa3ee381/downloading.mp4", 52214894),
    "opening-1440.mp4": ("/video/11f96d401fa291d3/opening-1440.mp4", 460188036),
    "opening-2160.mp4": ("/video/2811a11ca0d758f3/opening-2160.mp4", 700323404),
    "opening-720.mp4": ("/video/d776c9efb94adcc6/opening-720.mp4", 187251601),
    "opening.mp4": ("/video/460f0469cc6221c3/opening.mp4", 319582274),
    "studio-2160.mp4": ("/video/0c7fa613c2f09ae9/studio-2160.mp4", 63080899),
    "studio-720.mp4": ("/video/e72d46765bb7b65c/studio-720.mp4", 11559553),
    "studio.mp4": ("/video/4966028110444ecd/studio.mp4", 22426947),
    "title-2160.mp4": ("/video/bc86cf668a79081a/title-2160.mp4", 19930216),
    "title-720.mp4": ("/video/13b2d4e3a8b8c00a/title-720.mp4", 4909479),
    "title.mp4": ("/video/d5d0fc2ec4a5fd7e/title.mp4", 9925139),
    "wasted-720.mp4": ("/video/ef6e9dc6366df723/wasted-720.mp4", 1351738),
    "wasted.mp4": ("/video/8ed2e60f163edbe8/wasted.mp4", 2295984),
}

SEGMENTS = [
    f"/video/2811a11ca0d758f3/opening-2160-{i}.mp4"
    for i in range(14)
]

failed = []
completed = 0
lock = trio.Lock()
overall_bar = None


def file_size(path):
    try:
        return os.path.getsize(path)
    except OSError:
        return 0


async def download_file(client, url, destination, expected_size):
    os.makedirs(os.path.dirname(destination) or ".", exist_ok=True)

    current = file_size(destination)

    if current == expected_size:
        tqdm.write(f"[SKIP] {os.path.basename(destination)}")
        return True

    if current > expected_size:
        os.remove(destination)
        current = 0

    for attempt in range(RETRIES):
        offset = file_size(destination)
        headers = {"Range": f"bytes={offset}-"} if offset else {}

        try:
            async with client.stream(
                "GET", url, headers=headers, timeout=120
            ) as response:

                if offset and response.status_code == 206:
                    mode = "ab"
                elif response.status_code == 200:
                    mode = "wb"
                    offset = 0
                else:
                    response.raise_for_status()
                    raise Exception(f"HTTP {response.status_code}")

                with open(destination, mode) as f, tqdm(
                    total=expected_size,
                    initial=offset,
                    unit="B",
                    unit_scale=True,
                    desc=os.path.basename(destination),
                    position=1,
                    leave=False,
                    dynamic_ncols=True
                ) as bar:
                    async for chunk in response.aiter_bytes(CHUNK_SIZE):
                        f.write(chunk)
                        bar.update(len(chunk))

            if file_size(destination) == expected_size:
                tqdm.write(f"[OK] {os.path.basename(destination)}")
                return True

            raise Exception(
                f"Size mismatch: {file_size(destination)}/{expected_size}"
            )

        except Exception as e:
            tqdm.write(f"[RETRY {attempt + 1}] {destination}: {e}")
            await trio.sleep(attempt + 1)

    return False


async def download_segmented(client, name, size):
    destination = os.path.join(MEDIA, name)

    if file_size(destination) == size:
        tqdm.write(f"[SKIP] {name}")
        return True

    parts = [destination + f".part{i}" for i in range(len(SEGMENTS))]
    results = [False] * len(SEGMENTS)

    async def worker(i):
        start = i * SEGMENT_SIZE
        end = min(start + SEGMENT_SIZE, size) - 1
        expected = end - start + 1

        results[i] = await download_file(
            client,
            BASE + SEGMENTS[i],
            parts[i],
            expected
        )

    async with trio.open_nursery() as nursery:
        for i in range(len(SEGMENTS)):
            nursery.start_soon(worker, i)

    if not all(results):
        return False

    temp = destination + ".tmp"

    with open(temp, "wb") as output:
        for part in parts:
            with open(part, "rb") as source:
                while chunk := source.read(CHUNK_SIZE):
                    output.write(chunk)

    if file_size(temp) != size:
        return False

    os.replace(temp, destination)

    for part in parts:
        os.remove(part)

    tqdm.write(f"[OK] {name}")
    return True


async def main():
    global completed

    limits = httpx.Limits(
        max_connections=CONNECTIONS,
        max_keepalive_connections=CONNECTIONS
    )

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                      "AppleWebKit/537.36 Chrome/149.0.0.0 Safari/537.36",
        "Accept": "*/*",
        "Referer": "https://www.grandtheftgta.com/",
    }

    async with httpx.AsyncClient(
        headers=headers,
        limits=limits,
        follow_redirects=True
    ) as client:

        semaphore = trio.Semaphore(CONNECTIONS)

        with tqdm(
            total=len(FILMS),
            desc="Overall",
            position=0,
            unit="file",
            dynamic_ncols=True
        ) as overall:

            async def worker(name, path, size):
                global completed

                async with semaphore:
                    if name == "opening-2160.mp4":
                        ok = await download_segmented(client, name, size)
                    else:
                        ok = await download_file(
                            client,
                            BASE + path,
                            os.path.join(MEDIA, name),
                            size
                        )

                    async with lock:
                        completed += 1
                        overall.update(1)

                        if not ok:
                            failed.append(name)

            async with trio.open_nursery() as nursery:
                for name, (path, size) in FILMS.items():
                    nursery.start_soon(worker, name, path, size)

    with open("failed.txt", "w", encoding="utf-8") as f:
        f.write("\n".join(failed))

    print("\n========== FINISHED ==========")
    print(f"Successful: {len(FILMS) - len(failed)}/{len(FILMS)}")
    print(f"Failed: {len(failed)}")
    print(f"Output: {os.path.abspath(MEDIA)}")


if __name__ == "__main__":
    trio.run(main)
