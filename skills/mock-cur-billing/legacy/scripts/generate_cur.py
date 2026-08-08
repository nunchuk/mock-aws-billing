#!/usr/bin/env python3
"""rule-based CUR 1.0 Legacy 仿真账单生成器。

设计：自顶向下确定性分解（金额优先、用量反推）+ 残差校正。
    target → service 预算 → usage_type 预算 → 日金额（temporal shape）
    → usage_amount = cost / rate → line_item_type 后处理重标注（SP/RI/EDP/Fee）
    → 474 列宽行 → 分区 snappy parquet。

用法：
    python3 generate_cur.py --scenario web_ecommerce --target 100000 \
        --start 2024-05 --end 2024-06 --payer 123456789012 --out ./out --seed 42
    python3 generate_cur.py --validate ./out
"""
import argparse
import calendar
import hashlib
import random
import sys
import uuid
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).parent))
from cur_columns import CUR_COLUMNS, pyarrow_schema  # noqa: E402

SKILL_DIR = Path(__file__).parent.parent
CENT = Decimal("0.01")


# ---------------------------------------------------------------------------
# 残差安全分配：所有层级复用，保证精确加总
# ---------------------------------------------------------------------------


def distribute(budget: Decimal, weights: list[float]) -> list[Decimal]:
    """按权重把 budget 分到各桶，四舍五入到 cent，最后一桶吃残差。"""
    total_w = sum(weights)
    out, acc = [], Decimal("0")
    for w in weights[:-1]:
        v = (budget * Decimal(str(w)) / Decimal(str(total_w))).quantize(CENT, ROUND_HALF_UP)
        out.append(v)
        acc += v
    out.append(budget - acc)
    return out


# ---------------------------------------------------------------------------
# temporal shapes：返回长度=天数的权重向量
# ---------------------------------------------------------------------------


def shape_flat(days, first_dow, rng):
    return [1.0 + rng.uniform(-0.02, 0.02) for _ in range(days)]


def shape_diurnal_web(days, first_dow, rng):
    w = []
    for d in range(days):
        dow = (first_dow + d) % 7  # 0=Mon
        base = 0.62 if dow >= 5 else 1.0
        w.append(base * (1.0 + rng.uniform(-0.08, 0.08)))
    return w


def shape_growth(days, first_dow, rng):
    return [(0.9 + 0.2 * d / max(days - 1, 1)) * (1.0 + rng.uniform(-0.01, 0.01))
            for d in range(days)]


def shape_month_start_spike(days, first_dow, rng):
    return [1.0] + [0.0] * (days - 1)


TEMPORAL = {
    "flat": shape_flat,
    "diurnal_web": shape_diurnal_web,
    "growth": shape_growth,
    "month_start_spike": shape_month_start_spike,
}


# ---------------------------------------------------------------------------
# 中间表示：一条待落盘的 line item
# ---------------------------------------------------------------------------


class Item:
    __slots__ = ("day", "type", "product_code", "usage_type", "usage_amount",
                 "rate", "cost", "account", "rate_info", "extras")

    def __init__(self, day, type_, product_code, usage_type, usage_amount,
                 rate, cost, account, rate_info, extras=None):
        self.day = day
        self.type = type_
        self.product_code = product_code
        self.usage_type = usage_type
        self.usage_amount = usage_amount
        self.rate = rate
        self.cost = cost                       # Decimal, line_item_unblended_cost
        self.account = account
        self.rate_info = rate_info or {}
        self.extras = extras or {}


# ---------------------------------------------------------------------------
# 月度生成
# ---------------------------------------------------------------------------


def month_days(ym: str):
    y, m = int(ym[:4]), int(ym[5:7])
    return y, m, calendar.monthrange(y, m)[1], datetime(y, m, 1).weekday()


def linked_account_ids(payer: str, profile: dict) -> list[tuple[str, float, str]]:
    """linked account id 由 payer 派生（payer 尾数递增），保证与 payer 同族且稳定。"""
    out = []
    base = int(payer)
    for la in profile["accounts"]["linked_accounts"]:
        out.append((f"{(base + la['id_suffix']) % 10**12:012d}", la["weight"], la["env_tag"]))
    return out


def generate_month(profile, rates, target: Decimal, ym: str, payer: str, seed: int):
    y, m, days, first_dow = month_days(ym)
    rng = random.Random(f"{seed}:{ym}")
    accounts = linked_account_ids(payer, profile)

    # L1: target → service
    svc_budgets = distribute(target, [s["weight"] for s in profile["service_mix"]])
    items: list[Item] = []

    for svc, svc_budget in zip(profile["service_mix"], svc_budgets):
        # L2: service → usage_type
        ut_budgets = distribute(svc_budget, [u["weight"] for u in svc["usage_types"]])
        for ut, ut_budget in zip(svc["usage_types"], ut_budgets):
            key = f"{svc['product_code']}::{ut['usage_type']}"
            rinfo = rates[key]
            rate = Decimal(str(rinfo["on_demand_rate"]))
            # L3: usage_type → 天
            shape = TEMPORAL[ut["temporal"]](days, first_dow, rng)
            daily = distribute(ut_budget, shape)
            # L4: 天 → linked account（每天每账号一行）
            for d, day_cost in enumerate(daily):
                if day_cost == 0:
                    continue
                acct_costs = distribute(day_cost, [a[1] for a in accounts])
                for (acct, _, env), c in zip(accounts, acct_costs):
                    if c == 0:
                        continue
                    usage_amount = float(c / rate)
                    items.append(Item(d, "Usage", svc["product_code"], ut["usage_type"],
                                      usage_amount, rate, c, acct, rinfo,
                                      {"env": env}))

    # ---- 后处理：line_item_type 重标注（不改 unblended 总额） ----
    items = apply_savings_plans(items, profile, rng, payer)
    items = apply_reserved_instances(items, profile, rng, payer, ym)
    extra = []
    extra += make_edp_discounts(items, profile, accounts, ym)
    extra += make_support_fee(items, profile, payer, ym)
    return items + extra, days


def apply_savings_plans(items, profile, rng, payer):
    sp = profile["commitments"]["savings_plans"]
    if not sp["enabled"]:
        return items
    arn = f"arn:aws:savingsplans::{payer}:savingsplan/{uuid.UUID(int=rng.getrandbits(128))}"
    eligible = [i for i in items if i.type == "Usage" and i.rate_info.get("sp_eligible")]
    rng.shuffle(eligible)
    covered_target = sum((i.cost for i in eligible), Decimal("0")) * Decimal(str(sp["coverage"]))
    acc = Decimal("0")
    for i in eligible:
        if acc >= covered_target:
            break
        i.type = "SavingsPlanCoveredUsage"
        sp_rate = i.rate * (1 - Decimal(str(sp["discount_vs_ondemand"])))
        i.extras["sp_arn"] = arn
        i.extras["sp_rate"] = sp_rate
        i.extras["sp_effective_cost"] = (i.cost * (1 - Decimal(str(sp["discount_vs_ondemand"])))).quantize(CENT, ROUND_HALF_UP)
        acc += i.cost
    return items


def apply_reserved_instances(items, profile, rng, payer, ym):
    ri = profile["commitments"].get("reserved_instances") or {}
    if not ri.get("enabled"):
        return items
    eligible = [i for i in items if i.type == "Usage" and i.rate_info.get("ri_eligible")]
    rng.shuffle(eligible)
    covered_target = sum((i.cost for i in eligible), Decimal("0")) * Decimal(str(ri["coverage"]))
    sub_id = str(rng.getrandbits(40))
    acc = Decimal("0")
    covered = []
    for i in eligible:
        if acc >= covered_target:
            break
        acc += i.cost
        covered.append(i)

    # 被覆盖行 → DiscountedUsage：unblended=0，effective = OD×(1-discount)
    # 其 OD 金额转移到月初 RIFee 行（保持月度 unblended 总额不变）
    ri_fee_total = Decimal("0")
    for i in covered:
        eff = (i.cost * (1 - Decimal(str(ri["effective_discount"])))).quantize(CENT, ROUND_HALF_UP)
        ri_fee_total += i.cost
        i.type = "DiscountedUsage"
        i.extras["ri_effective_cost"] = eff
        i.extras["ri_subscription_id"] = sub_id
        i.extras["od_cost"] = i.cost   # OD 等值，供 pricing_public_on_demand_cost / target 口径
        i.cost = Decimal("0")

    if ri_fee_total > 0:
        # RIFee 行 unblended = 覆盖行的 OD 全额（重标注、不改月度 unblended 总额，保证 target 精度）。
        # RI 折扣只体现在 reservation_* 摊销列（节省金额看 effective_cost 口径）。
        fee = ri_fee_total
        amortized = (fee * (1 - Decimal(str(ri["effective_discount"])))).quantize(CENT, ROUND_HALF_UP)
        upfront = (amortized * Decimal(str(ri.get("upfront_ratio", 0)))).quantize(CENT, ROUND_HALF_UP)
        recurring = amortized - upfront
        first = covered[0]
        items.append(Item(0, "RIFee", first.product_code, first.usage_type + ":RIFee",
                          0.0, Decimal("0"), fee, first.account, first.rate_info,
                          {"ri_subscription_id": sub_id,
                           "ri_upfront": upfront, "ri_recurring": recurring,
                           "ri_count": len(covered)}))
    return items


def make_edp_discounts(items, profile, accounts, ym):
    edp = profile["discounts"]["edp"]
    if not edp["enabled"]:
        return []
    rate = Decimal(str(edp["rate"]))
    # 按 (service, account) 聚合出负数行
    base: dict[tuple, Decimal] = {}
    proto: dict[tuple, Item] = {}
    for i in items:
        if i.rate_info.get("edp_eligible") and i.type in ("Usage", "SavingsPlanCoveredUsage", "RIFee"):
            k = (i.product_code, i.account)
            base[k] = base.get(k, Decimal("0")) + i.cost
            proto.setdefault(k, i)
    out = []
    for k, b in sorted(base.items()):
        disc = -(b * rate).quantize(CENT, ROUND_HALF_UP)
        if disc == 0:
            continue
        p = proto[k]
        out.append(Item(0, "EdpDiscount", k[0], "EdpDiscount", 0.0, Decimal("0"),
                        disc, k[1], p.rate_info, {"edp": True}))
    return out


def make_support_fee(items, profile, payer, ym):
    plan = profile.get("support", {}).get("plan")
    if not plan:
        return []
    usage_total = sum((i.cost for i in items if i.cost > 0), Decimal("0"))
    # Business Support 阶梯
    tiers = [(Decimal("10000"), Decimal("0.10")), (Decimal("80000"), Decimal("0.07")),
             (Decimal("250000"), Decimal("0.05")), (None, Decimal("0.03"))]
    fee, prev = Decimal("0"), Decimal("0")
    remaining = usage_total
    for cap, pct in tiers:
        band = remaining if cap is None else min(remaining, cap - prev)
        if band <= 0:
            break
        fee += band * pct
        remaining -= band
        prev = cap if cap is not None else prev
    fee = max(fee, Decimal("100")).quantize(CENT, ROUND_HALF_UP)
    return [Item(0, "Fee", "AWSSupportBusiness", "Dollar", float(fee), Decimal("1"),
                 fee, payer,
                 {"product_name": "AWS Support (Business)", "servicecode": "AWSSupportBusiness",
                  "pricing_unit": "Dollar", "region": "", "operation": "",
                  "edp_eligible": False,
                  "description": "AWS Support (Business)"},
                 {"support": True})]


# ---------------------------------------------------------------------------
# Item → 474 列宽行
# ---------------------------------------------------------------------------


def item_to_row(i: Item, ym: str, payer: str, days: int, rng: random.Random,
                resource_pool: dict) -> dict:
    y, m = int(ym[:4]), int(ym[5:7])
    start = datetime(y, m, 1) + timedelta(days=i.day)
    end = start + timedelta(days=1)
    bill_start = datetime(y, m, 1)
    bill_end = datetime(y + (m == 12), m % 12 + 1, 1)
    ri_fee_span = i.type == "RIFee"
    usage_start = bill_start if ri_fee_span else start
    usage_end = bill_end if ri_fee_span else end

    r = i.rate_info
    row = {
        "identity_line_item_id": hashlib.sha256(
            f"{payer}:{ym}:{i.day}:{i.type}:{i.product_code}:{i.usage_type}:{i.account}:{i.cost}".encode()
        ).hexdigest()[:52],
        "identity_time_interval": f"{usage_start:%Y-%m-%dT%H:%M:%SZ}/{usage_end:%Y-%m-%dT%H:%M:%SZ}",
        "bill_invoice_id": hashlib.sha256(f"inv:{payer}:{ym}".encode()).hexdigest()[:10].upper(),
        "bill_invoicing_entity": "Amazon Web Services, Inc.",
        "bill_billing_entity": "AWS",
        "bill_bill_type": "Anniversary",
        "bill_payer_account_id": payer,
        "bill_billing_period_start_date": bill_start,
        "bill_billing_period_end_date": bill_end,
        "line_item_usage_account_id": i.account,
        "line_item_line_item_type": i.type,
        "line_item_usage_start_date": usage_start,
        "line_item_usage_end_date": usage_end,
        "line_item_product_code": i.product_code,
        "line_item_usage_type": i.usage_type if i.type != "RIFee" else i.usage_type.replace(":RIFee", ""),
        "line_item_operation": r.get("operation", "") if i.type != "RIFee" else "RunInstances",
        "line_item_availability_zone": "",
        "line_item_resource_id": "",
        "line_item_usage_amount": round(i.usage_amount, 10),
        "line_item_normalization_factor": None,
        "line_item_normalized_usage_amount": None,
        "line_item_currency_code": "USD",
        "line_item_unblended_rate": str(i.rate) if i.rate else "",
        "line_item_unblended_cost": float(i.cost),
        "line_item_blended_rate": str(i.rate) if i.rate else "",
        "line_item_blended_cost": float(i.cost),
        "line_item_line_item_description": r.get("description", i.type),
        "line_item_tax_type": "",
        "line_item_net_unblended_rate": "",
        "line_item_net_unblended_cost": float(i.cost),
        "line_item_legal_entity": "Amazon Web Services, Inc.",
        "product_product_name": r.get("product_name", ""),
        "product_region": r.get("region", ""),
        "product_region_code": r.get("region", ""),
        "product_servicecode": r.get("servicecode", i.product_code),
        "product_instance_type": r.get("instance_type", ""),
        "product_location": _region_location(r.get("region", "")),
        "product_location_type": "AWS Region" if r.get("region") else "",
        "pricing_currency": "USD",
        "pricing_term": "OnDemand",
        "pricing_unit": r.get("pricing_unit", ""),
        "pricing_public_on_demand_cost": float(i.cost),
        "pricing_public_on_demand_rate": str(i.rate) if i.rate else "",
    }

    # 资源 id（instance/volume 类才有；小池稳定复用）
    if i.usage_type.startswith(("BoxUsage", "InstanceUsage", "NodeUsage")):
        pool_key = (i.product_code, i.usage_type, i.account)
        if pool_key not in resource_pool:
            n = rng.randint(2, 5)
            prefix = "i-" if i.product_code == "AmazonEC2" else ""
            mk = (lambda: prefix + hashlib.sha256(f"{pool_key}:{rng.random()}".encode()).hexdigest()[:17]) \
                if prefix else (lambda: f"{i.product_code.lower().replace('amazon','')}-{hashlib.sha256(str(rng.random()).encode()).hexdigest()[:12]}")
            resource_pool[pool_key] = [mk() for _ in range(n)]
        row["line_item_resource_id"] = rng.choice(resource_pool[pool_key])
        az_region = r.get("region", "us-east-1")
        row["line_item_availability_zone"] = az_region + rng.choice("abc")

    # tags
    env = i.extras.get("env")
    if env:
        row["resource_tags_user_environment"] = env
        row["resource_tags_user_team"] = {"prod": "platform", "staging": "platform", "dev": "dev-tools"}[env]

    # line_item_type 特有列
    if i.type == "SavingsPlanCoveredUsage":
        row["pricing_term"] = "SavingsPlan"
        row["savings_plan_savings_plan_a_r_n"] = i.extras["sp_arn"]
        row["savings_plan_savings_plan_rate"] = float(i.extras["sp_rate"])
        row["savings_plan_savings_plan_effective_cost"] = float(i.extras["sp_effective_cost"])
        row["savings_plan_used_commitment"] = float(i.extras["sp_effective_cost"])
        row["line_item_net_unblended_cost"] = float(i.extras["sp_effective_cost"])
    elif i.type == "DiscountedUsage":
        row["pricing_term"] = "Reserved"
        row["reservation_effective_cost"] = float(i.extras["ri_effective_cost"])
        row["reservation_subscription_id"] = i.extras["ri_subscription_id"]
        row["line_item_unblended_rate"] = "0"
        row["line_item_blended_rate"] = "0"
        row["line_item_net_unblended_cost"] = 0.0
        row["pricing_public_on_demand_cost"] = float(i.extras.get("od_cost", 0))
        row["line_item_line_item_description"] = "USD 0.0 hourly fee per " + (r.get("instance_type") or "instance")
    elif i.type == "RIFee":
        row["pricing_term"] = "Reserved"
        row["reservation_subscription_id"] = i.extras["ri_subscription_id"]
        row["reservation_amortized_upfront_fee_for_billing_period"] = float(i.extras["ri_upfront"])
        row["reservation_recurring_fee_for_usage"] = float(i.extras["ri_recurring"])
        row["reservation_number_of_reservations"] = str(i.extras["ri_count"])
        row["line_item_line_item_description"] = f"{r.get('instance_type') or 'instance'} reservation applied"
    elif i.type == "EdpDiscount":
        row["discount_edp_discount"] = float(i.cost)
        row["discount_total_discount"] = float(i.cost)
        row["pricing_term"] = ""
        row["line_item_line_item_description"] = "EDP Discount"
        row["pricing_public_on_demand_cost"] = 0.0
    elif i.type == "Fee":
        row["pricing_term"] = ""

    return row


def _region_location(region: str) -> str:
    return {
        "us-east-1": "US East (N. Virginia)",
        "us-west-2": "US West (Oregon)",
        "ap-northeast-1": "Asia Pacific (Tokyo)",
        "eu-west-1": "EU (Ireland)",
    }.get(region, "")


# ---------------------------------------------------------------------------
# 写 parquet
# ---------------------------------------------------------------------------


def write_month(rows: list[dict], out_root: Path, payer: str, ym: str):
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pyarrow_schema()
    cols = {name: [] for name, _ in CUR_COLUMNS}
    for row in rows:
        for name, typ in CUR_COLUMNS:
            v = row.get(name)
            if v is None and typ == "string":
                v = ""
            cols[name].append(v)
    table = pa.Table.from_pydict(cols, schema=schema)
    part = out_root / f"payer={payer}" / f"year={ym[:4]}" / f"month={int(ym[5:7]):02d}"
    part.mkdir(parents=True, exist_ok=True)
    fname = hashlib.sha256(f"{payer}:{ym}".encode()).hexdigest()[:32] + ".snappy.parquet"
    pq.write_table(table, part / fname, compression="snappy")
    return part / fname, table.num_rows


# ---------------------------------------------------------------------------
# 生成主流程
# ---------------------------------------------------------------------------


def iter_months(start: str, end: str):
    y, m = int(start[:4]), int(start[5:7])
    ye, me = int(end[:4]), int(end[5:7])
    while (y, m) <= (ye, me):
        yield f"{y:04d}-{m:02d}"
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def cmd_generate(args):
    profile = yaml.safe_load((SKILL_DIR / "scenarios" / f"{args.scenario}.yaml").read_text())
    rates = yaml.safe_load((SKILL_DIR / "rate_catalog.yaml").read_text())["rates"]

    # 校验 profile 引用的 rate 是否齐全
    missing = [f"{s['product_code']}::{u['usage_type']}"
               for s in profile["service_mix"] for u in s["usage_types"]
               if f"{s['product_code']}::{u['usage_type']}" not in rates]
    if missing:
        sys.exit(f"rate_catalog 缺少: {missing}")

    target = Decimal(str(args.target))
    out_root = Path(args.out)
    print(f"scenario={args.scenario}  target=${target:,}/月  payer={args.payer}  seed={args.seed}")

    for ym in iter_months(args.start, args.end):
        items, days = generate_month(profile, rates, target, ym, args.payer, args.seed)
        rng = random.Random(f"{args.seed}:{ym}:rows")
        pool: dict = {}
        rows = [item_to_row(i, ym, args.payer, days, rng, pool) for i in items]
        f, n = write_month(rows, out_root, args.payer, ym)
        usage_sum = sum((i.cost for i in items if i.type in
                         ("Usage", "SavingsPlanCoveredUsage", "DiscountedUsage", "RIFee")), Decimal("0"))
        print(f"  {ym}: rows={n:,}  usage_gross=${usage_sum:,}  → {f}")
    print("done")


# ---------------------------------------------------------------------------
# 校验
# ---------------------------------------------------------------------------


def cmd_validate(args):
    import duckdb

    con = duckdb.connect()
    glob_pat = f"{args.validate}/**/*.parquet"
    con.execute(f"CREATE VIEW cur AS SELECT * FROM read_parquet('{glob_pat}', hive_partitioning=1)")

    ncols = con.execute("SELECT count(*) FROM (DESCRIBE cur)").fetchone()[0]
    print(f"[1] 列数: {ncols}（474 + 分区 payer/year/month = 477）", "PASS" if ncols == 477 else "FAIL")

    print("\n[2] 月度 usage_gross（Usage 族 unblended 合计，按 payer）:")
    for payer, ym, total in con.execute("""
        SELECT CAST(payer AS VARCHAR), strftime(line_item_usage_start_date, '%Y-%m') ym,
               ROUND(SUM(line_item_unblended_cost),2)
        FROM cur WHERE line_item_line_item_type IN
            ('Usage','SavingsPlanCoveredUsage','DiscountedUsage','RIFee')
        GROUP BY 1, 2 ORDER BY 1, 2""").fetchall():
        print(f"    payer={payer}  {ym}: ${total:,.2f}")

    print("\n[3] service mix（Usage 族）:")
    for pc, total, pct in con.execute("""
        WITH u AS (SELECT * FROM cur WHERE line_item_line_item_type IN
            ('Usage','SavingsPlanCoveredUsage','DiscountedUsage','RIFee'))
        SELECT line_item_product_code, ROUND(SUM(line_item_unblended_cost),2) t,
               ROUND(100*SUM(line_item_unblended_cost)/(SELECT SUM(line_item_unblended_cost) FROM u),1)
        FROM u GROUP BY 1 ORDER BY t DESC""").fetchall():
        print(f"    {pc:24s} ${total:>12,.2f}  {pct}%")

    print("\n[4] line_item_type 汇总:")
    for t, n, total in con.execute("""
        SELECT line_item_line_item_type, count(*), ROUND(SUM(line_item_unblended_cost),2)
        FROM cur GROUP BY 1 ORDER BY 3 DESC""").fetchall():
        print(f"    {t:26s} rows={n:>7,}  ${total:>12,.2f}")

    edp_pos = con.execute("SELECT count(*) FROM cur WHERE line_item_line_item_type='EdpDiscount' AND line_item_unblended_cost>=0").fetchone()[0]
    print(f"\n[5] EdpDiscount 全为负: {'PASS' if edp_pos==0 else f'FAIL ({edp_pos} 行 >=0)'}")

    sp = con.execute("""
        SELECT ROUND(SUM(CASE WHEN line_item_line_item_type='SavingsPlanCoveredUsage' THEN line_item_unblended_cost END)
             / SUM(CASE WHEN line_item_line_item_type IN ('Usage','SavingsPlanCoveredUsage') THEN line_item_unblended_cost END), 3)
        FROM cur WHERE line_item_product_code='AmazonEC2' AND line_item_usage_type LIKE 'BoxUsage%'""").fetchone()[0]
    print(f"[6] EC2 BoxUsage SP 覆盖率: {sp}")

    print("\n[7] 日趋势（前 14 天 usage 合计）:")
    for d, total in con.execute("""
        SELECT strftime(line_item_usage_start_date, '%m-%d') d, ROUND(SUM(line_item_unblended_cost),0)
        FROM cur WHERE line_item_line_item_type IN ('Usage','SavingsPlanCoveredUsage')
        GROUP BY line_item_usage_start_date ORDER BY line_item_usage_start_date LIMIT 14""").fetchall():
        print(f"    {d}: ${total:>10,.0f}")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--scenario", help="场景名（scenarios/ 下的 yaml）")
    ap.add_argument("--target", type=float, help="目标月度 usage gross 总额（USD）")
    ap.add_argument("--start", help="起始月 YYYY-MM")
    ap.add_argument("--end", help="结束月 YYYY-MM（含）")
    ap.add_argument("--payer", default="123456789012", help="payer 账号（12 位）")
    ap.add_argument("--out", default="./out", help="输出根目录")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--validate", metavar="DIR", help="校验模式：对已生成目录跑自检")
    args = ap.parse_args()

    if args.validate:
        cmd_validate(args)
    else:
        if not (args.scenario and args.target and args.start and args.end):
            ap.error("generate 模式需要 --scenario --target --start --end")
        cmd_generate(args)


if __name__ == "__main__":
    main()
