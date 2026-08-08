# mock-aws-billing

Generate realistic, logically consistent mock AWS Cost and Usage Reports (CUR). Output is partitioned Parquet in **CUR Legacy format (474 columns)** that you can upload to S3 and query with Athena, exactly like a real CUR data lake.

## Layout

```
skills/mock-cur-billing/
├── legacy/                 # CUR Legacy (a.k.a. CUR 1.0) generator — current
│   ├── SKILL.md            # Claude Code skill: CUR knowledge + guided Q&A workflow
│   ├── scripts/
│   │   ├── generate_cur.py # rule-based generator: target spend → consistent line items → Parquet
│   │   └── cur_columns.py  # authoritative 474-column CUR Legacy schema
│   ├── scenarios/*.yaml    # preset workload profiles (service mix / temporal shapes / SP/RI/EDP)
│   └── rate_catalog.yaml   # usage_type → OD rate table used by the scenarios
└── cur2/                   # CUR 2.0 (Data Exports) — reserved, not implemented yet
```

| Path | Purpose |
|------|---------|
| `skills/mock-cur-billing/legacy/` | Mock CUR Legacy generator (474-col schema, Hive-partitioned Parquet) |
| `skills/mock-cur-billing/cur2/` | Placeholder for CUR 2.0 / Data Exports support |
| `requirements.txt` | Python deps (pyarrow, PyYAML; DuckDB optional for validation) |

## Quick start

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt

.venv/bin/python skills/mock-cur-billing/legacy/scripts/generate_cur.py \
    --scenario web_ecommerce \
    --target 100000 \
    --start 2024-05 --end 2024-06 \
    --payer 123456789012 \
    --out ./out --seed 42

# self-check: spend accuracy / service mix / daily pattern / line item consistency
.venv/bin/python skills/mock-cur-billing/legacy/scripts/generate_cur.py --validate ./out
```

Output layout (same Hive partitioning as a real CUR data lake):

```
out/payer=123456789012/year=2024/month=05/*.snappy.parquet
out/payer=123456789012/year=2024/month=06/*.snappy.parquet
```

Upload to S3 (`aws s3 sync ./out s3://<bucket>/cur-mock/data/`), then create an external table in Athena — a DDL template is included in `legacy/SKILL.md`.

## Preset scenarios

- `web_ecommerce` — traffic-driven web/e-commerce stack: EC2 + CloudFront + ALB + S3 + RDS + ElastiCache, weekday/weekend cycles, 40% SP coverage, EDP, Business Support
- `enterprise_it` — steady-state enterprise stack: EC2 + EBS + RDS + VPC + CloudWatch, RDS RIs (one-time RIFee at the start of the month) + SP, EDP, Business Support
- `data_ai` (planned) — Bedrock + SageMaker + EMR + Redshift
- `marketplace_credit` (planned) — Marketplace subscriptions and credits on top of any scenario

## What "realistic" means here

- Monthly usage-gross total hits your `--target` to the cent (top-down allocation with residual correction)
- Line item types behave like a real bill: SP-covered usage keeps the OD-equivalent `unblended_cost` with a lower `savings_plan_..._effective_cost`; RI-covered usage bills at $0 with amortization on the RIFee; EDP shows up as negative discount rows; Support fee follows the tiered pricing
- Full 474-column schema, sparse values — just like a real CUR, so any CUR query you already have (Athena, DuckDB, CUR Query Library SQL) works as-is
- Fully reproducible: same `--seed` → byte-identical output

## Extending

Add a scenario = drop a YAML into `legacy/scenarios/` (service mix weights + temporal shapes + commitments). New usage types only need a matching entry in `legacy/rate_catalog.yaml`. No code changes required.
