# CUR 2.0 (Data Exports) — reserved

Placeholder for the CUR 2.0 generator. Not implemented yet.

Planned differences vs `../legacy/`:

- **Schema**: ~140 columns instead of 474; nested `product` / `resource_tags` / `cost_category` map columns instead of one flat column per attribute
- **Partitioning**: `billing_period` (e.g. `billing_period=2024-05`) instead of `year=/month=`
- **Delivery format**: Data Exports (Parquet + `metadata/` manifests) instead of the legacy report manifest layout

The plan is to reuse the same allocation engine (scenario profiles, rate catalog, waterfall allocation, line item generators) from `../legacy/scripts/` and swap the row builder + writer, so scenarios and rates stay shared between both formats.
