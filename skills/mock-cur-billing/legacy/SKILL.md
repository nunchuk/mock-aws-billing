---
name: mock-cur-billing
description: 生成仿造真实的、有使用逻辑的 AWS CUR 账单（CUR 1.0 Legacy 474 列，分区 parquet，可上 S3 + Athena 查询）。当用户想生成 mock/仿真/测试用 AWS 账单、CUR 数据、成本数据集时使用。
---

# Mock CUR Billing — 仿造 AWS CUR 账单生成

## 你要做什么

通过分层问答收集用户需求 → 运行生成脚本产出 CUR 1.0 Legacy 分区 parquet → 跑自检并向用户展示摘要。

## 问答流程（三层，避免把用户问烦）

### 第一层：必问（一次性问齐 4 个）

1. **业务场景**（`--scenario`）：
   - `web_ecommerce` — Web/电商流量型：EC2+CloudFront+ALB+S3+RDS+ElastiCache，工作日高/周末低，SP 40%，EDP 6%，Business Support
   - `enterprise_it` — 企业 IT/混合型：EC2+EBS+RDS+VPC+CloudWatch 稳态，RDS RI（月初一次性 RIFee）+ SP 35%，EDP 8%
   - `data_ai` — 数据/AI 平台型：Bedrock（Claude/Nova 模型推理）+ SageMaker + EMR + Redshift + Glue，推理波动大，SageMaker SP + Redshift RI
   - `marketplace_credit` — 企业骨架 + Marketplace 月费订阅（独立 billing entity/invoice）+ 每月 credit 抵扣
2. **账期**：起止月（`--start`/`--end`，YYYY-MM，含两端）。追问：**最后一个月是整月，还是月中截止？**（月中截止用 `--through YYYY-MM-DD`（含当日），模拟真实 CUR 当月滚动写入的形态，适合测试"本月至今"类分析）
3. **月度金额**：单月金额（`--target`）。多月账期时追问趋势：
   - 每月持平 → 只给 `--target`
   - 月环比增长 → `--target 100000 --growth 5`（每月 +5%）
   - 每月自定义 → `--targets 100000,120000,95000`（个数=月数）
   - 口径：金额指 AWS billing entity 的 Usage 族 unblended 月合计，精确到 cent；Marketplace/事件/Credit/Support/EDP 都在其外叠加
4. **payer 账号**（`--payer`，12 位，默认 `123456789012`）

### 第二层：确认项（展示场景默认值，问"直接用还是调整？"，只对要调整的展开）

| 项 | CLI | 场景默认 |
|---|-----|---------|
| linked account 数量 | `--accounts N`（权重递减分布，prod/staging/dev 自动分层） | 场景自带 3-4 个 |
| SP 覆盖率 | `--sp-coverage 0.5`（0 = 关闭） | 场景 30-40% |
| RI 覆盖率 | `--ri-coverage 0.6`（0 = 关闭） | 场景 50-60% 或无 |
| 全按需 | `--no-commitments`（禁用 SP+RI） | — |
| EDP 折扣率 | `--edp-rate 0.08`（0 = 关闭） | 场景 5-8% |
| Support plan | `--support business/enterprise/developer/none` | 多数场景 business |
| 排除服务 | `--exclude AmazonElastiCache,AWSELB`（剩余权重自动归一化） | — |
| 多 region 分摊 | `--regions "us-east-1:0.5,ap-northeast-1:0.3,eu-west-1:0.2"` | enterprise_it 自带 3 region，其余单 us-east-1 |

多 region 行为：非 us-east-1 的 usage_type 自动加区域前缀（`APN1-BoxUsage:m5.xlarge`、`EU-…`，真实 CUR 惯例）并应用区域价差系数；自带区域前缀的 usage_type（Bedrock `USE1-*`、CloudFront `US-*`）视为绑定区域不参与分摊。支持的 region 见 `generate_cur.py` 的 `REGIONS` 表，新增 region 在该表加一行（prefix/价差/location）。

### 第三层：高级可选（默认跳过，用户主动提到才配置）

- **异常事件注入**（`--events events.yaml`）：让账单"有故事"，适合练 drill-down/异常检测。参考 `events.example.yaml`，三种事件（金额均在 target 之外）：
  - `spike`：某天某服务用量放大 N 倍，多出部分走纯 OD（突发超出 SP/RI 承诺——真实 spike 的形态）
  - `new_service`：某日上线新服务，`ramp_days` 天线性爬坡到满负荷月费
  - `credit`：某天一次性 credit 到账（负数行）
- **粒度**（`--granularity hourly`）：小时级行（行数 ×24，`identity_time_interval` 按小时切，白天高凌晨低），默认 daily
- **seed**（`--seed`，默认 42）：同 seed 字节级可复现；**输出目录**（`--out`，默认 `./out`）

## 运行与自检

```bash
python3 <skill目录>/scripts/generate_cur.py \
    --scenario data_ai --target 80000 --growth 5 \
    --start 2024-05 --end 2024-07 --payer 111122223333 \
    --events my_events.yaml --out ./out --seed 42

python3 <skill目录>/scripts/generate_cur.py --validate ./out
```

依赖：`pyarrow`、`pyyaml`（validate 另需 `duckdb`）。若项目有 `.venv/` 用 `.venv/bin/python`。

自检项：477 列、每 payer 月度金额、service mix、line_item_type 汇总、billing entity 拆分（AWS vs Marketplace）、EdpDiscount/Credit 全负、SP 覆盖率、日趋势。把摘要给用户看。多场景混在同一目录时，对单 payer 子目录单独 validate。

产物结构（与真实 CUR 数据湖一致的 Hive 分区）：

```
out/payer=<payer>/year=YYYY/month=MM/<hash>.snappy.parquet
```

## CUR 1.0 背景知识（回答用户问题时用）

- **474 列 schema** 固化在 `scripts/cur_columns.py`，遵循 AWS CUR Legacy data dictionary（Athena 集成的 snake_case 列名）。列全、值稀疏是常态：真实账单大多数 `product_*` 列也是空的。
- **关键列**：
  - `line_item_line_item_type`：Usage / SavingsPlanCoveredUsage / DiscountedUsage / RIFee / EdpDiscount / Fee / Credit / Tax / Refund…
  - 金额：`line_item_unblended_cost`（gross）、`line_item_net_unblended_cost`（净）、`pricing_public_on_demand_cost`（OD 等值）
  - 维度：`line_item_product_code`、`line_item_usage_type`、`line_item_operation`、`product_region_code`、`line_item_usage_account_id`、`bill_billing_entity`（AWS / AWS Marketplace）
- **金额自洽逻辑**（本生成器实现的口径）：
  - SP 覆盖行：`unblended_cost` = OD 等值，`savings_plan_savings_plan_effective_cost` = 折后实付（省钱率 = 1 − effective/unblended）
  - RI 覆盖行（DiscountedUsage）：`unblended_cost = 0`，`reservation_effective_cost` = 摊销实付；对应 OD 金额转移到月初一次性 RIFee 行（月度 unblended 总额不变）
  - EdpDiscount：按 (service, account) 聚合的负数行，`discount_edp_discount` 同值
  - Marketplace 订阅：`bill_billing_entity='AWS Marketplace'`、独立 invoice、vendor 进 `line_item_legal_entity`
  - Support Fee：business/enterprise/developer 阶梯费率算在 usage gross 之上
- **场景/费率可扩展**：加场景 = 在 `scenarios/` 加 YAML（service_mix 权重 + temporal shape + commitments，可选 regions/marketplace/credits 块）；引用新 usage_type 需在 `rate_catalog.yaml` 补条目。temporal shape：`flat` / `diurnal_web` / `growth` / `batch_ai` / `month_start_spike`。

## 费率缺失时：用 AWS Pricing MCP 现查并固化

用户要的服务/usage_type 不在 `rate_catalog.yaml` 时，**不要拍脑袋编价格**，按此流程补：

1. 若可用 [aws-pricing-mcp-server](https://awslabs.github.io/mcp/servers/aws-pricing-mcp-server)（或其他定价查询工具），查该服务的 **OnDemand 单价**（按 region、instance type / 计量单位定位 SKU）
2. 把结果**写入** `rate_catalog.yaml` 成为新条目（us-east-1 基准价；多 region 价差由 `REGIONS` 表系数派生），注释标注来源与日期：`# fetched 2026-08 via aws-pricing-mcp`
3. 再运行生成器。**生成器本身只读本地 catalog、零网络依赖**——这是刻意设计：保证同 seed 可复现、离线可用；MCP 只在"补 catalog"这一步使用
4. 注意 Price List 的 SKU 维度与 CUR `usage_type` 命名不一一对应，写条目时按现有条目的命名风格转换（如 EC2 → `BoxUsage:<type>`、RDS → `InstanceUsage:<type>`、存储 → `<Family>-Storage`/`TimedStorage-ByteHrs`）
5. RI/SP 折扣参数同理：可用 MCP 查 1yr/3yr Reserved/SP 报价，换算成场景的 `discount_vs_ondemand` / `effective_discount`（比默认拍的 0.24-0.32 更有依据）

没有 MCP 可用时，参考现有条目的量级手动估一个合理值，并在注释里标 `# estimated`。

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
