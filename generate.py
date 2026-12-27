"""Reproducible bank switch and independent end-of-day statement fixtures."""
import argparse
import csv
import json
import random
from pathlib import Path

CHANNELS = ("UPI", "CARD", "ATM", "LOAN")
FIELDS = "txn customer day channel paise status version".split()


def generate(root, n, customers):
    if min(n, customers) < 1:
        raise ValueError("positive sizes required")
    root.mkdir(parents=True, exist_ok=False)
    rng = random.Random(360)
    with (root / "customers.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["customer", "since", "branch", "segment"])
        for c in range(1, customers + 1):
            w.writerow([c, "2026-01-01", c % 20, "STANDARD"])
            if c % 5 == 0:
                w.writerow([c, "2026-01-16", (c+1) % 20, "PLUS"])
    with (root/"payments.jsonl").open("w") as raw, (root/"statement.csv").open("w", newline="") as bank, (root/"late.jsonl").open("w") as late:
        w = csv.writer(bank)
        w.writerow(["txn", "settled"])
        for i in range(1, n+1):
            amount = rng.randint(100, 12000000)
            status = "FAILED" if i % 17 == 0 else "POSTED"
            event = dict(zip(FIELDS, [i, rng.randint(1, customers),
                          f"2026-01-{rng.randint(1,31):02}", rng.choice(CHANNELS), amount, status, 1]))
            raw.write(json.dumps(event)+"\n")
            if i % 100 == 0:
                raw.write(json.dumps(event)+"\n")
            if i % 250 == 0:
                raw.write(json.dumps(dict(event, txn=-i, paise=-1))+"\n")
            if status == "FAILED":
                continue
            if i % 71 == 0:
                late.write(json.dumps(dict(event, version=2, status="REVERSED"))+"\n")
                continue
            if i % 997:
                w.writerow([i, amount + (100 if i % 503 == 0 else 0)])
        w.writerow([n+1, 35000])


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=10000)
    p.add_argument("--customers", type=int, default=500)
    p.add_argument("--out", type=Path, default=Path("run"))
    a = p.parse_args()
    generate(a.out, a.rows, a.customers)
