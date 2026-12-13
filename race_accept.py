import argparse
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
from urllib.request import Request, urlopen


def accept(base_url, driver, start):
    request = Request(f"{base_url}/drivers/{driver}/accept", method="POST")
    start.wait(timeout=5)
    try:
        with urlopen(request, timeout=5) as reply:
            return reply.status, json.load(reply)
    except HTTPError as reply:
        with reply:
            return reply.code, json.load(reply)


def main():
    parser = argparse.ArgumentParser(description="Send two ride accepts together.")
    parser.add_argument("--url", default="http://127.0.0.1:8001")
    args = parser.parse_args()
    drivers = ("bea", "casey")
    start = threading.Barrier(len(drivers))

    try:
        with ThreadPoolExecutor(max_workers=len(drivers)) as pool:
            jobs = [pool.submit(accept, args.url.rstrip("/"), driver, start)
                    for driver in drivers]
            results = [job.result() for job in jobs]
    except (OSError, ValueError, threading.BrokenBarrierError) as error:
        parser.exit(1, f"Could not run the demo: {error}\n")

    for driver, (status, body) in zip(drivers, results):
        print(f"{driver}: HTTP {status} {json.dumps(body)}")

    if sorted(status for status, _ in results) != [200, 409]:
        parser.exit(1, "Expected one success and one conflict. Start with an open ride and offers for Bea and Casey.\n")

    winner = next(body["driver"] for status, body in results if status == 200)
    print(f"Assigned driver: {winner}")


if __name__ == "__main__":
    main()
