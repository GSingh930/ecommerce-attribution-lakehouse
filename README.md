# E-Commerce Attribution Lakehouse

A medallion-architecture data pipeline that unifies multiple product-discovery
sources into a single SKU-level attribution fact model, built with **PySpark**
and **Delta-style layered processing** on fully synthetic data.

> This is a clean-room portfolio project. It reconstructs a production pattern I
> designed at scale (5M+ monthly sessions) using generated data and generic
> schemas — no proprietary code, data, or infrastructure.

---

## What it demonstrates

- **Medallion architecture** — Bronze (raw) -> Silver (cleaned/typed) -> Gold
  (conformed facts) -> Platinum (attribution + conversion resolution).
- **Window functions** — `LAG`/`LEAD` and `row_number` to reconstruct each
  visitor's touch sequence across a session timeline.
- **Multi-source unification** — 8 product-discovery channels (typed search,
  autofill, browsing, internal/external campaign, product-rec tray, launch,
  save-for-later) merged into one SKU-level fact.
- **Cross-visit conversion resolution** — same-day + prior-day (30-day lookback)
  attribution windows.
- **Incremental upserts** — idempotent MERGE-style deduplication so re-runs are
  safe.
- **Partitioning & performance** — partitioned writes and skew-aware joins.
- **Data quality** — row-count reconciliation and funnel-integrity checks
  (view -> cart -> checkout) between layers.

## Architecture

```
   raw events (synthetic)
          |
   [ BRONZE ]  ingest, schema-on-read, dedup
          |
   [ SILVER ]  type/clean, sessionize, channel mapping
          |
   [  GOLD  ]  conformed SKU-event fact, funnel flags
          |
   [PLATINUM]  first/last touch, cross-visit conversion, attribution weights
          |
   analytics-ready attribution fact
```

## Tech

Python 3.10+, PySpark 3.5, pandas (synthetic generator). Runs locally with a
single `pip install -r requirements.txt`.

## Quickstart

```bash
pip install -r requirements.txt
python generate_data.py            # writes synthetic raw events to ./data/raw
python pipeline.py                 # runs bronze -> platinum, writes ./data/platinum
python pipeline.py --show          # prints sample attribution output + QA checks
```

## Repo layout

```
ecommerce-attribution-lakehouse/
├── README.md
├── requirements.txt
├── generate_data.py        # synthetic clickstream generator
├── pipeline.py             # medallion bronze -> platinum pipeline
├── docs/architecture.md    # design notes & decisions
└── .gitignore
```

## Notes on the data

All data is randomly generated. Channels, SKUs, visitor IDs, and timestamps are
synthetic and bear no relationship to any real company, product, or customer.

## License

MIT
