# Architecture & Design Notes

## Why medallion

Layering the pipeline (Bronze -> Silver -> Gold -> Platinum) keeps each stage
single-purpose and independently testable:

| Layer | Responsibility | Key techniques |
|-------|----------------|----------------|
| Bronze | Raw ingest, idempotent dedup | `row_number()` over natural key |
| Silver | Typing, sessionization, timeline | `to_timestamp`, `LAG`/`LEAD`, `row_number` |
| Gold | Conformed SKU-event fact, funnel flags | boolean funnel columns |
| Platinum | First/last touch, cross-visit attribution | windowed first/last, conversion join |

## Attribution logic

- **First/last touch** per `(visitor, sku)` is computed with ordered windows.
- **Cross-visit resolution** joins checkout events back to earlier discovery
  touches so a conversion can be credited to a touch from a *prior* visit
  (30-day lookback in the production analogue).
- Unmatched conversions fall back to an explicit `unattributed` bucket rather
  than being dropped, preserving row-count reconciliation.

## Data quality

Two automated checks run at the end of the pipeline:

1. **Funnel monotonicity** — views >= carts >= checkouts.
2. **Conversion reconciliation** — every checkout resolves to exactly one
   attribution row (no silent drops from the join).

## Performance choices

- **Adaptive Query Execution** enabled for skew-aware joins.
- **Partitioned writes** by conversion month to keep downstream reads pruned.
- Shuffle partitions tuned down for local runs; raise for cluster scale.

## Scaling to production

On a real cluster this pattern extends to Delta Lake (ACID `MERGE` instead of
`row_number` dedup), streaming ingest via Auto Loader, and orchestration via
scheduled jobs — all swappable without changing the layer contracts.
