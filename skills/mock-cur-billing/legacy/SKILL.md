---
name: mock-cur-billing
description: 生成仿造真实的、有使用逻辑的 AWS CUR 账单（CUR 1.0 Legacy 474 列，分区 parquet，可上 S3 + Athena 查询）。当用户想生成 mock/仿真/测试用 AWS 账单、CUR 数据、成本数据集时使用。
---

# Mock CUR Billing — 仿造 AWS CUR 账单生成

## 你要做什么

通过预设问题收集用户需求，然后运行本 skill 自带的生成脚本产出 CUR 1.0 Legacy 格式的分区 parquet，并跑自检向用户展示结果。

## 第一步：问答引导（必须先收集齐再运行）

依次向用户确认以下参数（给出默认值，用户可直接接受）：

1. **业务场景**（`--scenario`）：
   - `web_ecommerce` — Web/电商流量型：EC2+CloudFront+ALB+S3+RDS+ElastiCache，流量驱动、工作日高/周末低，SP 覆盖 40% compute，EDP 6%，Business Support
   - `enterprise_it` — 企业 IT/混合型：EC2+EBS+RDS+VPC+CloudWatch 稳态负载，RDS RI（RIFee 月初一次性）+ SP 35%，EDP 8%，Business Support
2. **目标月度金额**（`--target`，USD）：指 Usage 族（Usage/SavingsPlanCoveredUsage/DiscountedUsage/RIFee）unblended cost 月合计，生成误差 < 0.5%（实际精确到 cent）。EdpDiscount（负数）/Support Fee 在此之外叠加。
3. **时间范围**（`--start` / `--end`，YYYY-MM，含两端）
4. **payer 账号**（`--payer`，12 位，默认 `123456789012`）：linked account 会由 payer 尾数派生
5. **随机种子**（`--seed`，默认 42）：同 seed 结果完全可复现

## 第二步：运行生成

```bash
python3 <skill目录>/scripts/generate_cur.py \
    --scenario web_ecommerce --target 100000 \
    --start 2024-05 --end 2024-06 \
    --payer 123456789012 --out ./out --seed 42
```

依赖：`pyarrow`、`pyyaml`（校验另需 `duckdb`）。若项目有 `.venv/` 用 `.venv/bin/python`。

产物结构（与真实 CUR 数据湖一致的 Hive 分区）：

```
out/payer=<payer>/year=YYYY/month=MM/<hash>.snappy.parquet
```

## 第三步：自检并向用户展示

```bash
python3 <skill目录>/scripts/generate_cur.py --validate ./out
```

检查项：477 列（474+3 分区键）、每 payer 月度 usage_gross 是否命中 target、service mix 占比、line_item_type 汇总（EdpDiscount 必须全负）、SP 覆盖率、日趋势峰谷。把输出摘要给用户看。

注意：`--validate` 对目录内**所有 payer 混算** service mix；若目录里有多个场景，对单一 payer 子目录（`./out/payer=<id>`）单独 validate。

## CUR 1.0 背景知识（回答用户问题时用）

- **474 列 schema** 固化在 `scripts/cur_columns.py`，遵循 AWS CUR Legacy data dictionary（Athena 集成的 snake_case 列名）。列全、值稀疏是常态：真实账单大多数 `product_*` 列也是空的。
- **关键列**：
  - `line_item_line_item_type`：Usage / SavingsPlanCoveredUsage / DiscountedUsage / RIFee / EdpDiscount / Fee / Tax / Credit / Refund…
  - 金额：`line_item_unblended_cost`（gross）、`line_item_net_unblended_cost`（净）、`pricing_public_on_demand_cost`（OD 等值）
  - 维度：`line_item_product_code`、`line_item_usage_type`、`line_item_operation`、`product_region_code`、`line_item_usage_account_id`
- **金额自洽逻辑**（本生成器实现的口径）：
  - SP 覆盖行：`unblended_cost` = OD 等值，`savings_plan_savings_plan_effective_cost` = 折后实付（省钱率 = 1 − effective/unblended）
  - RI 覆盖行（DiscountedUsage）：`unblended_cost = 0`，`reservation_effective_cost` = 摊销实付；对应 OD 金额转移到月初一次性 RIFee 行（月度 unblended 总额不变）
  - EdpDiscount：按 (service, account) 聚合的负数行，`discount_edp_discount` 同值
  - Support Fee：Business 阶梯（10%/7%/5%/3%）算在 usage gross 之上
- **场景/费率可扩展**：加场景 = 在 `scenarios/` 加 YAML（service_mix 权重 + temporal shape + commitments）；引用新 usage_type 需在 `rate_catalog.yaml` 补 rate 条目。temporal shape 现有：`flat` / `diurnal_web` / `growth` / `month_start_spike`。

## 上传 S3 与 Athena 建表

```bash
aws s3 sync ./out s3://<your-bucket>/cur-mock/data/
```

```sql
CREATE DATABASE IF NOT EXISTS mock_cur;

-- 用 Glue Crawler 最省事；手动建表模板（只列常用列，其余列同理按 cur_columns.py 补）：
CREATE EXTERNAL TABLE mock_cur.cur_legacy (
  identity_line_item_id string,
  identity_time_interval string,
  bill_invoice_id string,
  bill_billing_entity string,
  bill_payer_account_id string,
  bill_billing_period_start_date timestamp,
  bill_billing_period_end_date timestamp,
  line_item_usage_account_id string,
  line_item_line_item_type string,
  line_item_usage_start_date timestamp,
  line_item_usage_end_date timestamp,
  line_item_product_code string,
  line_item_usage_type string,
  line_item_operation string,
  line_item_availability_zone string,
  line_item_resource_id string,
  line_item_usage_amount double,
  line_item_unblended_rate string,
  line_item_unblended_cost double,
  line_item_line_item_description string,
  product_product_name string,
  product_region_code string,
  product_instance_type string,
  pricing_term string,
  pricing_unit string,
  pricing_public_on_demand_cost double,
  reservation_effective_cost double,
  savings_plan_savings_plan_effective_cost double,
  discount_edp_discount double
)
PARTITIONED BY (payer string, year string, month string)
STORED AS PARQUET
LOCATION 's3://<your-bucket>/cur-mock/data/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

MSCK REPAIR TABLE mock_cur.cur_legacy;
```

验证查询（与真实 CUR 查询习惯一致）：

```sql
SELECT line_item_product_code, ROUND(SUM(line_item_unblended_cost),2) AS cost
FROM mock_cur.cur_legacy
WHERE year='2024' AND month='05'
  AND line_item_line_item_type NOT IN ('Tax')
GROUP BY 1 ORDER BY cost DESC;
```
