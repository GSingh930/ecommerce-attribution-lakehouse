"""
Synthetic clickstream generator for the E-Commerce Attribution Lakehouse.

Produces raw product-discovery events with NO relationship to any real company.
Output: ./data/raw/events.parquet
"""
import os
import random
import argparse
from datetime import datetime, timedelta

import pandas as pd

CHANNELS = [
    "search_typed", "search_autofill", "browsing", "external_campaign",
    "internal_campaign", "product_rec_tray", "launch", "save_for_later",
]
EVENT_TYPES = ["view", "cart", "checkout"]
BANNERS = ["banner_a", "banner_b", "banner_c"]


def gen(n_visitors: int, seed: int = 42) -> pd.DataFrame:
    random.seed(seed)
    rows = []
    start = datetime(2026, 1, 1)
    for v in range(n_visitors):
        visitor_id = f"vis_{v:07d}"
        n_visits = random.randint(1, 4)
        for _ in range(n_visits):
            visit_id = f"vst_{random.randint(0, 9_999_999):08d}"
            visit_day = start + timedelta(days=random.randint(0, 60))
            sku_pool = [f"SKU{random.randint(1000, 9999)}" for _ in range(random.randint(1, 5))]
            t = visit_day + timedelta(minutes=random.randint(0, 240))
            # a visit is a sequence of events across a few SKUs
            for _ in range(random.randint(1, 8)):
                sku = random.choice(sku_pool)
                # funnel probability: most views, fewer carts, fewest checkouts
                etype = random.choices(EVENT_TYPES, weights=[0.7, 0.22, 0.08])[0]
                rows.append({
                    "visitor_id": visitor_id,
                    "visit_id": visit_id,
                    "event_ts": t.isoformat(),
                    "capture_date": visit_day.date().isoformat(),
                    "sku": sku,
                    "channel": random.choice(CHANNELS),
                    "event_type": etype,
                    "banner": random.choice(BANNERS),
                })
                t += timedelta(seconds=random.randint(5, 600))
    # inject ~3% duplicate rows to exercise dedup logic downstream
    df = pd.DataFrame(rows)
    dupes = df.sample(frac=0.03, random_state=seed)
    return pd.concat([df, dupes], ignore_index=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--visitors", type=int, default=20_000)
    ap.add_argument("--out", default="./data/raw")
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    df = gen(args.visitors)
    path = os.path.join(args.out, "events.parquet")
    df.to_parquet(path, index=False)
    print(f"wrote {len(df):,} rows ({df['visitor_id'].nunique():,} visitors) -> {path}")
