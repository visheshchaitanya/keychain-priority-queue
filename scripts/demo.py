"""Concurrent HTTP demo. Python 3.9+ standard library, no packages required."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
import json
import math
from threading import Barrier, Event
import time
import uuid


def request(client, path, data=None, expected=(200,), method="POST"):
    body = None if data is None else json.dumps(data)
    start = time.perf_counter()
    client.request(method, path, body, {"Content-Type": "application/json"})
    response = client.getresponse()
    raw = response.read()
    elapsed_ms = (time.perf_counter() - start) * 1000
    if response.status not in expected:
        raise RuntimeError(f"{method} {path}: {response.status} {raw[:200]!r}")
    return raw, elapsed_ms


def run(port, workers, each, scrape):
    """Each producer submits 'each' jobs. Each consumer acknowledges the same count."""
    name = "demo-" + uuid.uuid4().hex[:10]
    base = "/queues/" + name
    start = Barrier(2 * workers)
    stop = Event()
    deadline = time.monotonic() + 90

    def connect():
        return HTTPConnection("127.0.0.1", port, timeout=10)

    setup = connect()
    request(setup, "/queues", {"name": name, "visibilityTimeoutMs": 30000, "retryLimit": 2}, (201,))
    setup.close()

    def produce(producer):
        client = connect()
        samples = []
        start.wait(timeout=10)
        for i in range(each):
            payload = f"{producer}-{i}".ljust(256, "x")
            message = {"payload": payload, "priority": ("LOW", "MEDIUM", "HIGH")[i % 3]}
            raw, ms = request(client, base + "/messages", message, (201,))
            samples.append((json.loads(raw)["messageId"], payload, ms))
        client.close()
        return samples

    def consume():
        client = connect()
        samples = []
        start.wait(timeout=10)
        while len(samples) < each:
            if time.monotonic() > deadline or stop.is_set():
                raise TimeoutError("missing work or failed peer")
            raw, ms = request(client, base + "/dequeue", expected=(200, 204))
            if not raw:
                time.sleep(0.002)
                continue
            item = json.loads(raw)
            if item["deliveryNumber"] != 1:
                raise RuntimeError("unexpected retry")
            mid = item["messageId"]
            request(client, f"{base}/messages/{mid}/ack", {"receipt": item["receipt"]}, (204,))
            samples.append((mid, item["payload"], ms))
        client.close()
        return samples

    def monitor():
        count = 0
        client = connect()
        while not stop.is_set():
            request(client, "/metrics", method="GET")
            count += 1
            stop.wait(0.1)
        client.close()
        return count

    with ThreadPoolExecutor(max_workers=2 * workers + 1) as pool:
        scraper = pool.submit(monitor) if scrape else None
        producers = [pool.submit(produce, i) for i in range(workers)]
        consumers = [pool.submit(consume) for _ in range(workers)]
        try:
            sent = [sample for task in producers for sample in task.result()]
            acked = [sample for task in consumers for sample in task.result()]
        finally:
            stop.set()
        scrapes = scraper.result() if scraper else 0

    submitted = {mid: payload for mid, payload, _ in sent}
    completed = {mid: payload for mid, payload, _ in acked}
    if len(submitted) != workers * each or submitted != completed:
        raise RuntimeError("duplicate, lost or mismatched message ID or payload")
    check = connect()
    raw, _ = request(check, "/metrics", method="GET")
    check.close()
    gauges = [line for line in raw.decode().splitlines()
              if f'queue="{name}"' in line and "_per_second" not in line]
    if len(gauges) != 7 or any(float(line.split()[-1]) != 0 for line in gauges):
        raise RuntimeError(f"unexpected final queue state: {gauges}")

    def p95(samples):
        return sorted(ms for _, _, ms in samples)[math.ceil(0.95 * len(samples)) - 1]

    print(f"{len(submitted)} unique IDs acknowledged, 0 errors, {scrapes} scrapes, "
          f"p95 enqueue {p95(sent):.2f} ms, dequeue {p95(acked):.2f} ms")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--scrape", action="store_true", help="scrape metrics about every 100 ms")
    args = parser.parse_args()
    print("Warmup:", end=" ", flush=True)
    run(args.port, workers=2, each=25, scrape=False)
    print("Measured:", end=" ", flush=True)
    run(args.port, workers=4, each=250, scrape=args.scrape)
