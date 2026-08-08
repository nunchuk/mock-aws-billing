#!/usr/bin/env python3
"""rule-based CUR 1.0 Legacy 仿真账单生成器。

设计：自顶向下确定性分解（金额优先、用量反推）+ 残差校正。
    target → service 预算 → usage_type 预算 → 日金额（temporal shape）
    → usage_amount = cost / rate → line_item_type 后处理重标注（SP/RI/EDP/Fee）
    → 474 列宽行 → 分区 snappy parquet。

金额口径：
    --target 指每月 Usage 族（Usage/SavingsPlanCoveredUsage/DiscountedUsage/RIFee）
    中 billing_entity='AWS' 部分的 unblended 合计，精确到 cent。
    Marketplace 订阅、事件注入（spike/new_service）、Credit、Support Fee、
    EdpDiscount 都是 target 之外的叠加项。

用法：
    python3 generate_cur.py --scenario web_ecommerce --target 100000 \
        --start 2024-05 --end 2024-06 --payer 123456789012 --out ./out --seed 42
    python3 generate_cur.py --validate ./out
"""
import argparse
import calendar
import hashlib
import random
import re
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
# temporal shapes（日粒度）：返回长度=天数的权重向量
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


def shape_batch_ai(days, first_dow, rng):
    """工作日推理高峰、周末批处理低谷，波动比 web 流量大。"""
    w = []
    for d in range(days):
        dow = (first_dow + d) % 7
        base = 0.75 if dow >= 5 else 1.0
        w.append(base * (1.0 + rng.uniform(-0.15, 0.15)))
    return w


def shape_month_start_spike(days, first_dow, rng):
    return [1.0] + [0.0] * (days - 1)


TEMPORAL = {
    "flat": shape_flat,
    "diurnal_web": shape_diurnal_web,
    "growth": shape_growth,
    "batch_ai": shape_batch_ai,
    "month_start_spike": shape_month_start_spike,
}

# 小时粒度：日金额 → 24 小时的权重（按 temporal 类型选形态）
HOURLY = {
    # 白天高、凌晨低（本地时区视角的业务峰谷）
    "peaked": [0.5] * 7 + [0.8] + [1.2] * 10 + [1.0] * 5 + [0.6],
    "flat": [1.0] * 24,
}
HOURLY_BY_TEMPORAL = {"diurnal_web": "peaked", "batch_ai": "peaked"}


# ---------------------------------------------------------------------------
# region：多 region 分摊 + usage_type 前缀 + 区域价差
# ---------------------------------------------------------------------------

# 真实 CUR 惯例：us-east-1 的 usage_type 无前缀，其他 region 加区域码前缀。
# mult = 相对 us-east-1 的近似价差系数（量级合理即可，同 rate 表的原则）。
REGIONS = {
    "us-east-1":      {"prefix": "",      "mult": "1.00", "location": "US East (N. Virginia)"},
    "us-west-2":      {"prefix": "USW2-", "mult": "1.00", "location": "US West (Oregon)"},
    "eu-west-1":      {"prefix": "EU-",   "mult": "1.06", "location": "EU (Ireland)"},
    "ap-northeast-1": {"prefix": "APN1-", "mult": "1.25", "location": "Asia Pacific (Tokyo)"},
    "ap-southeast-1": {"prefix": "APS1-", "mult": "1.20", "location": "Asia Pacific (Singapore)"},
    "cn-north-1":     {"prefix": "CNN1-", "mult": "1.30", "location": "China (Beijing)"},
}

_RE_REGION_PREFIX = re.compile(r"^[A-Z]{2,4}\d?-")   # 已带区域前缀（USE1-/US-/APN1-…）不再二次加


def regionalize(rinfo: dict, usage_type: str, region: str):
    """把 us-east-1 基准 rate 条目派生为指定 region 的 (rinfo, rate, usage_type)。

    已带区域前缀的 usage_type（如 Bedrock USE1-*、CloudFront US-*）视为
    edge/绑定区域，不参与 region 分摊。
    """
    base_rate = Decimal(str(rinfo["on_demand_rate"]))
    if region == rinfo.get("region") or _RE_REGION_PREFIX.match(usage_type):
        return rinfo, base_rate, usage_type
    spec = REGIONS[region]
    r = dict(rinfo)
    r["region"] = region
    rate = (base_rate * Decimal(spec["mult"])).quantize(Decimal("0.0000000001"))
    return r, rate, spec["prefix"] + usage_type


def region_split(profile, opts) -> list[tuple[str, float]]:
    """region 权重列表：--regions 覆盖 > 场景 regions 块 > 单 us-east-1。"""
    if opts.regions_list:
        return opts.regions_list
    regs = profile.get("regions")
    if regs:
        return [(r["code"], r["weight"]) for r in regs]
    return [("us-east-1", 1.0)]


# ---------------------------------------------------------------------------
# 中间表示：一条待落盘的 line item
# ---------------------------------------------------------------------------


class Item:
    __slots__ = ("day", "hour", "type", "product_code", "usage_type", "usage_amount",
                 "rate", "cost", "account", "rate_info", "extras")

    def __init__(self, day, type_, product_code, usage_type, usage_amount,
                 rate, cost, account, rate_info, extras=None, hour=None):
        self.day = day
        self.hour = hour                       # None = 日级行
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


def build_accounts(payer: str, profile: dict, n_override: int | None) -> list[tuple[str, float, str]]:
    """linked account 列表 (id, weight, env)。--accounts N 覆盖场景默认拓扑。"""
    base = int(payer)
    if n_override:
        out = []
        for i in range(n_override):
            w = 0.72 ** i                       # 权重递减：少数账号占大头（真实组织形态）
            env = "prod" if i < max(1, round(n_override * 0.4)) else \
                  "staging" if i < max(2, round(n_override * 0.7)) else "dev"
            out.append((f"{(base + i + 1) % 10**12:012d}", w, env))
        return out
    return [(f"{(base + la['id_suffix']) % 10**12:012d}", la["weight"], la["env_tag"])
            for la in profile["accounts"]["linked_accounts"]]


def split_hours(day_cost: Decimal, temporal: str, granularity: str):
    """日金额 → [(hour|None, cost)]。日级返回单元素。"""
    if granularity != "hourly":
        return [(None, day_cost)]
    weights = HOURLY[HOURLY_BY_TEMPORAL.get(temporal, "flat")]
    return [(h, c) for h, c in enumerate(distribute(day_cost, weights)) if c != 0]


def generate_month(profile, rates, target: Decimal, ym: str, payer: str, seed: int, opts):
    y, m, days, first_dow = month_days(ym)
    rng = random.Random(f"{seed}:{ym}")
    accounts = build_accounts(payer, profile, opts.accounts)
    cutoff = opts.through_day if ym == opts.through_month else None  # 月中截止（仅末月）

    regions = region_split(profile, opts)

    # L1: target → service
    svc_budgets = distribute(target, [s["weight"] for s in profile["service_mix"]])
    items: list[Item] = []

    for svc, svc_budget in zip(profile["service_mix"], svc_budgets):
        # L2: service → usage_type
        ut_budgets = distribute(svc_budget, [u["weight"] for u in svc["usage_types"]])
        for ut, ut_budget in zip(svc["usage_types"], ut_budgets):
            key = f"{svc['product_code']}::{ut['usage_type']}"
            base_rinfo = rates[key]
            # L3: usage_type → region（绑定区域的 usage_type 不分摊，全额留在基准区）
            if _RE_REGION_PREFIX.match(ut["usage_type"]) or len(regions) == 1:
                reg_budgets = [(regions[0][0] if not _RE_REGION_PREFIX.match(ut["usage_type"])
                                else base_rinfo.get("region", "us-east-1"), ut_budget)]
            else:
                reg_budgets = list(zip([r[0] for r in regions],
                                       distribute(ut_budget, [r[1] for r in regions])))
            for region, reg_budget in reg_budgets:
                if reg_budget == 0:
                    continue
                rinfo, rate, usage_type = regionalize(base_rinfo, ut["usage_type"], region)
                # L4: region → 天
                shape = TEMPORAL[ut["temporal"]](days, first_dow, rng)
                daily = distribute(reg_budget, shape)
                # L5: 天 → linked account → (可选)小时
                for d, day_cost in enumerate(daily):
                    if day_cost == 0 or (cutoff and d >= cutoff):
                        continue    # 月中截止：只保留 cutoff 之前的天（真实滚动 CUR 的形态）
                    acct_costs = distribute(day_cost, [a[1] for a in accounts])
                    for (acct, _, env), c in zip(accounts, acct_costs):
                        if c == 0:
                            continue
                        for hour, hc in split_hours(c, ut["temporal"], opts.granularity):
                            if hc == 0:
                                continue
                            items.append(Item(d, "Usage", svc["product_code"], usage_type,
                                              float(hc / rate), rate, hc, acct, rinfo,
                                              {"env": env}, hour=hour))

    # ---- 后处理：line_item_type 重标注（不改 unblended 总额） ----
    # （spike / new_service 事件在 cmd_generate 里叠加：突发用量走纯 OD，不参与 SP/RI/EDP）
    items = apply_savings_plans(items, profile, rng, payer, opts)
    items = apply_reserved_instances(items, profile, rng, payer, ym, opts)
    extra = []
    extra += make_edp_discounts(items, profile, accounts, ym, opts)
    extra += make_support_fee(items, profile, payer, ym, opts)
    extra += make_marketplace(profile, ym, days, cutoff, accounts, payer, rng)
    extra += make_credits(profile, opts.events, ym, days, cutoff, accounts, rng)
    return items + extra, days


# ---------------------------------------------------------------------------
# 事件注入：spike / new_service（叠加在 target 之上）
# ---------------------------------------------------------------------------


def apply_spikes(items, events, ym, rates):
    """spike：把当天该 service 的现有 Usage 行金额放大 (factor-1) 倍作为新增 OD 行。

    新增行强制 OD（sp_eligible=False）：突发用量超出 SP/RI 承诺，走按需计费，
    这正是真实账单里 spike 的形态。
    """
    extra = []
    for ev in events:
        if ev.get("type") != "spike" or not ev["date"].startswith(ym):
            continue
        day = int(ev["date"][8:10]) - 1
        factor = Decimal(str(ev["factor"])) - 1
        if factor <= 0:
            continue
        for i in items:
            if (i.day == day and i.type == "Usage" and i.product_code == ev["product_code"]
                    and not i.extras.get("event")):
                c = (i.cost * factor).quantize(CENT, ROUND_HALF_UP)
                if c == 0:
                    continue
                rinfo = dict(i.rate_info)
                rinfo["sp_eligible"] = False
                rinfo["ri_eligible"] = False
                extra.append(Item(i.day, "Usage", i.product_code, i.usage_type,
                                  float(c / i.rate), i.rate, c, i.account, rinfo,
                                  {**i.extras, "event": "spike"}, hour=i.hour))
    return extra


def make_new_service_items(events, rates, ym, days, cutoff, accounts, rng):
    """new_service：从 start 日起线性爬坡（ramp_days 天到满负荷）的新增服务用量。"""
    out = []
    for ev in events:
        if ev.get("type") != "new_service":
            continue
        key = f"{ev['product_code']}::{ev['usage_type']}"
        if key not in rates:
            sys.exit(f"事件 new_service 引用的 {key} 不在 rate_catalog 中")
        rinfo = rates[key]
        rate = Decimal(str(rinfo["on_demand_rate"]))
        full_daily = Decimal(str(ev["monthly_cost_at_full"])) / Decimal(days)
        start_day = int(ev["start"][8:10]) - 1 if ev["start"].startswith(ym) else \
            (0 if ev["start"] < ym else None)
        if start_day is None:
            continue
        ramp = max(int(ev.get("ramp_days", 7)), 1)
        acct = accounts[0][0]                   # 新服务先在主账号上线
        for d in range(start_day, days):
            if cutoff and d >= cutoff:
                break
            fullness = min(1.0, (d - start_day + 1) / ramp)
            c = (full_daily * Decimal(str(fullness))).quantize(CENT, ROUND_HALF_UP)
            if c == 0:
                continue
            out.append(Item(d, "Usage", ev["product_code"], ev["usage_type"],
                            float(c / rate), rate, c, acct, rinfo,
                            {"env": "prod", "event": "new_service"}))
    return out


# ---------------------------------------------------------------------------
# SP / RI / EDP / Support（CLI 可覆盖场景默认）
# ---------------------------------------------------------------------------


def apply_savings_plans(items, profile, rng, payer, opts):
    sp = dict(profile["commitments"]["savings_plans"])
    if opts.no_commitments:
        return items
    if opts.sp_coverage is not None:
        sp["coverage"], sp["enabled"] = opts.sp_coverage, opts.sp_coverage > 0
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
        disc = Decimal(str(sp["discount_vs_ondemand"]))
        i.extras["sp_arn"] = arn
        i.extras["sp_rate"] = i.rate * (1 - disc)
        i.extras["sp_effective_cost"] = (i.cost * (1 - disc)).quantize(CENT, ROUND_HALF_UP)
        acc += i.cost
    return items


def apply_reserved_instances(items, profile, rng, payer, ym, opts):
    ri = dict(profile["commitments"].get("reserved_instances") or {})
    if opts.no_commitments:
        return items
    if opts.ri_coverage is not None:
        ri["coverage"], ri["enabled"] = opts.ri_coverage, opts.ri_coverage > 0
        ri.setdefault("effective_discount", 0.32)
        ri.setdefault("upfront_ratio", 0.5)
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
    # 其 OD 金额转移到月初 RIFee 行（保持月度 unblended 总额不变）。
    # RI subscription 是 region 级的：按 region 分组出 RIFee（多 region 时 region 分布不失真）
    by_region: dict[str, list] = {}
    for i in covered:
        eff = (i.cost * (1 - Decimal(str(ri["effective_discount"])))).quantize(CENT, ROUND_HALF_UP)
        i.type = "DiscountedUsage"
        i.extras["ri_effective_cost"] = eff
        i.extras["ri_subscription_id"] = sub_id
        i.extras["od_cost"] = i.cost
        by_region.setdefault(i.rate_info.get("region", ""), []).append(i)

    for n, (region, group) in enumerate(sorted(by_region.items())):
        # RIFee 行 unblended = 该 region 覆盖行的 OD 全额（重标注、不改月度 unblended 总额）。
        # RI 折扣只体现在 reservation_* 摊销列（节省金额看 effective_cost 口径）。
        fee = sum((i.cost for i in group), Decimal("0"))
        for i in group:
            i.cost = Decimal("0")
        if fee == 0:
            continue
        amortized = (fee * (1 - Decimal(str(ri["effective_discount"])))).quantize(CENT, ROUND_HALF_UP)
        upfront = (amortized * Decimal(str(ri.get("upfront_ratio", 0)))).quantize(CENT, ROUND_HALF_UP)
        first = group[0]
        items.append(Item(0, "RIFee", first.product_code, first.usage_type + ":RIFee",
                          0.0, Decimal("0"), fee, first.account, first.rate_info,
                          {"ri_subscription_id": f"{sub_id}{n}",
                           "ri_upfront": upfront, "ri_recurring": amortized - upfront,
                           "ri_count": len(group)}))
    return items


def make_edp_discounts(items, profile, accounts, ym, opts):
    edp = dict(profile["discounts"]["edp"])
    if opts.edp_rate is not None:
        edp["rate"], edp["enabled"] = opts.edp_rate, opts.edp_rate > 0
    if not edp["enabled"]:
        return []
    rate = Decimal(str(edp["rate"]))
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
        out.append(Item(0, "EdpDiscount", k[0], "EdpDiscount", 0.0, Decimal("0"),
                        disc, k[1], proto[k].rate_info, {"edp": True}))
    return out


SUPPORT_TIERS = {
    # plan: (最低费用, [(阶梯上限, 费率), ...]，None=无上限)
    "business": (Decimal("100"), [(Decimal("10000"), Decimal("0.10")),
                                  (Decimal("80000"), Decimal("0.07")),
                                  (Decimal("250000"), Decimal("0.05")),
                                  (None, Decimal("0.03"))]),
    "enterprise": (Decimal("15000"), [(Decimal("150000"), Decimal("0.10")),
                                      (Decimal("500000"), Decimal("0.07")),
                                      (Decimal("1000000"), Decimal("0.05")),
                                      (None, Decimal("0.03"))]),
    "developer": (Decimal("29"), [(None, Decimal("0.03"))]),
}
SUPPORT_PRODUCT = {"business": ("AWSSupportBusiness", "AWS Support (Business)"),
                   "enterprise": ("OCBPremiumSupport", "AWS Support (Enterprise)"),
                   "developer": ("AWSDeveloperSupport", "AWS Support (Developer)")}


def make_support_fee(items, profile, payer, ym, opts):
    plan = (opts.support or profile.get("support", {}).get("plan") or "none").lower()
    if plan == "none" or plan not in SUPPORT_TIERS:
        return []
    usage_total = sum((i.cost for i in items if i.cost > 0), Decimal("0"))
    minimum, tiers = SUPPORT_TIERS[plan]
    fee, prev, remaining = Decimal("0"), Decimal("0"), usage_total
    for cap, pct in tiers:
        band = remaining if cap is None else min(remaining, cap - prev)
        if band <= 0:
            break
        fee += band * pct
        remaining -= band
        prev = cap if cap is not None else prev
    fee = max(fee, minimum).quantize(CENT, ROUND_HALF_UP)
    code, name = SUPPORT_PRODUCT[plan]
    return [Item(0, "Fee", code, "Dollar", float(fee), Decimal("1"), fee, payer,
                 {"product_name": name, "servicecode": code, "pricing_unit": "Dollar",
                  "region": "", "operation": "", "edp_eligible": False,
                  "description": name},
                 {"support": True})]


# ---------------------------------------------------------------------------
# Marketplace 订阅 与 Credit（target 之外的叠加）
# ---------------------------------------------------------------------------


def make_marketplace(profile, ym, days, cutoff, accounts, payer, rng):
    subs = (profile.get("marketplace") or {}).get("subscriptions") or []
    out = []
    for sub in subs:
        day = int(sub.get("billing_day", 1)) - 1
        if cutoff and day >= cutoff:
            continue
        fee = Decimal(str(sub["monthly_fee"])).quantize(CENT, ROUND_HALF_UP)
        out.append(Item(day, "Usage", sub.get("product_code", "MarketplaceSubscription"),
                        "SoftwareUsage", 1.0, fee, fee, accounts[0][0],
                        {"product_name": sub["name"], "servicecode": "AWSMarketplace",
                         "pricing_unit": "Units", "region": "", "operation": "",
                         "edp_eligible": False,
                         "description": f"{sub['name']} monthly subscription"},
                        {"mp_vendor": sub.get("vendor", ""), "marketplace": True}))
    return out


def make_credits(profile, events, ym, days, cutoff, accounts, rng):
    creds = list((profile.get("credits") or []))
    creds += [e for e in events if e.get("type") == "credit" and e["date"].startswith(ym)]
    out = []
    for cr in creds:
        day = (int(cr["date"][8:10]) - 1) if "date" in cr else int(cr.get("day", 5)) - 1
        if day >= days or (cutoff and day >= cutoff):
            continue
        amount = -abs(Decimal(str(cr["amount"]))).quantize(CENT, ROUND_HALF_UP)
        out.append(Item(day, "Credit", cr.get("product_code", "AmazonEC2"), "Credit",
                        0.0, Decimal("0"), amount, accounts[0][0],
                        {"product_name": "", "servicecode": "", "pricing_unit": "",
                         "region": "", "operation": "", "edp_eligible": False,
                         "description": cr.get("description", "AWS Credit")},
                        {"credit": True}))
    return out


# ---------------------------------------------------------------------------
# Item → 474 列宽行
# ---------------------------------------------------------------------------


def item_to_row(i: Item, ym: str, payer: str, days: int, rng: random.Random,
                resource_pool: dict) -> dict:
    y, m = int(ym[:4]), int(ym[5:7])
    start = datetime(y, m, 1) + timedelta(days=i.day, hours=i.hour or 0)
    end = start + (timedelta(hours=1) if i.hour is not None else timedelta(days=1))
    bill_start = datetime(y, m, 1)
    bill_end = datetime(y + (m == 12), m % 12 + 1, 1)
    ri_fee_span = i.type == "RIFee"
    usage_start = bill_start if ri_fee_span else start
    usage_end = bill_end if ri_fee_span else end

    r = i.rate_info
    is_mp = i.extras.get("marketplace")
    row = {
        "identity_line_item_id": hashlib.sha256(
            f"{payer}:{ym}:{i.day}:{i.hour}:{i.type}:{i.product_code}:{i.usage_type}:"
            f"{i.account}:{i.cost}:{i.extras.get('event','')}".encode()
        ).hexdigest()[:52],
        "identity_time_interval": f"{usage_start:%Y-%m-%dT%H:%M:%SZ}/{usage_end:%Y-%m-%dT%H:%M:%SZ}",
        "bill_invoice_id": hashlib.sha256(f"inv:{payer}:{ym}:{'mp' if is_mp else 'aws'}".encode()).hexdigest()[:10].upper(),
        "bill_invoicing_entity": "Amazon Web Services, Inc.",
        "bill_billing_entity": "AWS Marketplace" if is_mp else "AWS",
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
        "line_item_legal_entity": i.extras.get("mp_vendor") or r.get("legal_entity")
                                   or "Amazon Web Services, Inc.",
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
    if i.usage_type.startswith(("BoxUsage", "InstanceUsage", "NodeUsage", "Host", "Node:")):
        pool_key = (i.product_code, i.usage_type, i.account)
        if pool_key not in resource_pool:
            n = rng.randint(2, 5)
            prefix = "i-" if i.product_code in ("AmazonEC2", "ElasticMapReduce") else ""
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
    elif i.type == "Credit":
        row["pricing_term"] = ""
        row["pricing_public_on_demand_cost"] = 0.0
        row["line_item_line_item_description"] = r.get("description", "AWS Credit")
    elif i.type == "Fee":
        row["pricing_term"] = ""

    return row


def _region_location(region: str) -> str:
    spec = REGIONS.get(region)
    return spec["location"] if spec else ""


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


def monthly_targets(months: list[str], args) -> dict[str, Decimal]:
    """--targets csv 优先；否则 --target [+ --growth 月环比%]。"""
    if args.targets:
        vals = [Decimal(v.strip()) for v in args.targets.split(",")]
        if len(vals) != len(months):
            sys.exit(f"--targets 有 {len(vals)} 个值，但账期共 {len(months)} 个月")
        return dict(zip(months, vals))
    base = Decimal(str(args.target))
    g = 1 + Decimal(str(args.growth or 0)) / 100
    return {ym: (base * g ** i).quantize(CENT, ROUND_HALF_UP) for i, ym in enumerate(months)}


def load_profile(args) -> tuple[dict, dict]:
    profile = yaml.safe_load((SKILL_DIR / "scenarios" / f"{args.scenario}.yaml").read_text())
    rates = yaml.safe_load((SKILL_DIR / "rate_catalog.yaml").read_text())["rates"]

    if args.exclude:
        drop = {s.strip() for s in args.exclude.split(",")}
        kept = [s for s in profile["service_mix"] if s["product_code"] not in drop]
        if not kept:
            sys.exit("--exclude 把所有 service 都排除了")
        profile["service_mix"] = kept          # distribute() 自动按剩余权重归一化

    missing = [f"{s['product_code']}::{u['usage_type']}"
               for s in profile["service_mix"] for u in s["usage_types"]
               if f"{s['product_code']}::{u['usage_type']}" not in rates]
    if missing:
        sys.exit(f"rate_catalog 缺少: {missing}")
    return profile, rates


def cmd_generate(args):
    profile, rates = load_profile(args)
    months = list(iter_months(args.start, args.end))
    targets = monthly_targets(months, args)

    args.events = yaml.safe_load(Path(args.events).read_text())["events"] if args.events else []
    args.regions_list = None
    if args.regions:
        args.regions_list = []
        for part in args.regions.split(","):
            code, _, w = part.strip().partition(":")
            if code not in REGIONS:
                sys.exit(f"未知 region: {code}（支持: {', '.join(REGIONS)}）")
            args.regions_list.append((code, float(w or 1)))
    args.through_month, args.through_day = None, None
    if args.through:
        args.through_month = args.through[:7]
        args.through_day = int(args.through[8:10])
        if args.through_month != months[-1]:
            sys.exit("--through 必须落在最后一个账期月内")

    out_root = Path(args.out)
    print(f"scenario={args.scenario}  payer={args.payer}  seed={args.seed}"
          f"  granularity={args.granularity}"
          + (f"  through={args.through}" if args.through else ""))

    for ym in months:
        target = targets[ym]
        items, days = generate_month(profile, rates, target, ym, args.payer, args.seed, args)
        items += apply_spikes(items, args.events, ym, rates)
        items += make_new_service_items(args.events, rates, ym, days,
                                        args.through_day if ym == args.through_month else None,
                                        build_accounts(args.payer, profile, args.accounts),
                                        random.Random(f"{args.seed}:{ym}:ev"))
        rng = random.Random(f"{args.seed}:{ym}:rows")
        pool: dict = {}
        rows = [item_to_row(i, ym, args.payer, days, rng, pool) for i in items]
        f, n = write_month(rows, out_root, args.payer, ym)
        base = sum((i.cost for i in items
                    if i.type in ("Usage", "SavingsPlanCoveredUsage", "DiscountedUsage", "RIFee")
                    and not i.extras.get("event") and not i.extras.get("marketplace")), Decimal("0"))
        note = " (partial)" if ym == args.through_month else ""
        print(f"  {ym}: rows={n:,}  base_usage=${base:,}（target=${target:,}）{note}  → {f}")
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

    print("\n[2] 月度 usage_gross（Usage 族、billing_entity=AWS、按 payer；含事件叠加）:")
    for payer, ym, total in con.execute("""
        SELECT CAST(payer AS VARCHAR), strftime(line_item_usage_start_date, '%Y-%m') ym,
               ROUND(SUM(line_item_unblended_cost),2)
        FROM cur WHERE line_item_line_item_type IN
            ('Usage','SavingsPlanCoveredUsage','DiscountedUsage','RIFee')
          AND bill_billing_entity = 'AWS'
        GROUP BY 1, 2 ORDER BY 1, 2""").fetchall():
        print(f"    payer={payer}  {ym}: ${total:,.2f}")

    print("\n[3] service mix（Usage 族、AWS entity）:")
    for pc, total, pct in con.execute("""
        WITH u AS (SELECT * FROM cur WHERE line_item_line_item_type IN
            ('Usage','SavingsPlanCoveredUsage','DiscountedUsage','RIFee')
            AND bill_billing_entity='AWS')
        SELECT line_item_product_code, ROUND(SUM(line_item_unblended_cost),2) t,
               ROUND(100*SUM(line_item_unblended_cost)/(SELECT SUM(line_item_unblended_cost) FROM u),1)
        FROM u GROUP BY 1 ORDER BY t DESC""").fetchall():
        print(f"    {pc:24s} ${total:>12,.2f}  {pct}%")

    print("\n[4] line_item_type 汇总:")
    for t, n, total in con.execute("""
        SELECT line_item_line_item_type, count(*), ROUND(SUM(line_item_unblended_cost),2)
        FROM cur GROUP BY 1 ORDER BY 3 DESC""").fetchall():
        print(f"    {t:26s} rows={n:>8,}  ${total:>12,.2f}")

    print("\n[R] region 分布（Usage 族）:")
    for reg, total, pct in con.execute("""
        WITH u AS (SELECT * FROM cur WHERE line_item_line_item_type IN
            ('Usage','SavingsPlanCoveredUsage','DiscountedUsage','RIFee')
            AND product_region_code <> '')
        SELECT product_region_code, ROUND(SUM(line_item_unblended_cost),2) t,
               ROUND(100*SUM(line_item_unblended_cost)/(SELECT SUM(line_item_unblended_cost) FROM u),1)
        FROM u GROUP BY 1 ORDER BY t DESC""").fetchall():
        print(f"    {reg:16s} ${total:>12,.2f}  {pct}%")

    print("\n[5] billing entity 拆分（AWS vs Marketplace）:")
    for be, n, total in con.execute("""
        SELECT bill_billing_entity, count(*), ROUND(SUM(line_item_unblended_cost),2)
        FROM cur GROUP BY 1 ORDER BY 3 DESC""").fetchall():
        print(f"    {be:18s} rows={n:>8,}  ${total:>12,.2f}")

    edp_pos = con.execute("SELECT count(*) FROM cur WHERE line_item_line_item_type='EdpDiscount' AND line_item_unblended_cost>=0").fetchone()[0]
    cred_pos = con.execute("SELECT count(*) FROM cur WHERE line_item_line_item_type='Credit' AND line_item_unblended_cost>=0").fetchone()[0]
    print(f"\n[6] EdpDiscount 全为负: {'PASS' if edp_pos==0 else f'FAIL ({edp_pos})'}"
          f" | Credit 全为负: {'PASS' if cred_pos==0 else f'FAIL ({cred_pos})'}")

    sp = con.execute("""
        SELECT ROUND(SUM(CASE WHEN line_item_line_item_type='SavingsPlanCoveredUsage' THEN line_item_unblended_cost END)
             / NULLIF(SUM(CASE WHEN line_item_line_item_type IN ('Usage','SavingsPlanCoveredUsage') THEN line_item_unblended_cost END),0), 3)
        FROM cur WHERE line_item_product_code='AmazonEC2' AND line_item_usage_type LIKE 'BoxUsage%'""").fetchone()[0]
    print(f"[7] EC2 BoxUsage SP 覆盖率: {sp}")

    print("\n[8] 日趋势（前 14 天 usage 合计）:")
    for d, total in con.execute("""
        SELECT strftime(CAST(line_item_usage_start_date AS DATE), '%m-%d') d,
               ROUND(SUM(line_item_unblended_cost),0)
        FROM cur WHERE line_item_line_item_type IN ('Usage','SavingsPlanCoveredUsage')
        GROUP BY 1 ORDER BY 1 LIMIT 14""").fetchall():
        print(f"    {d}: ${total:>10,.0f}")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--scenario", help="场景名（scenarios/ 下的 yaml）")
    # 金额（三选一组合）
    ap.add_argument("--target", type=float, help="目标月度 usage gross（USD，AWS entity）")
    ap.add_argument("--growth", type=float, help="月环比增长 %%（配合 --target）")
    ap.add_argument("--targets", help="每月金额 csv（如 100000,120000），与账期月数一致")
    # 账期
    ap.add_argument("--start", help="起始月 YYYY-MM")
    ap.add_argument("--end", help="结束月 YYYY-MM（含）")
    ap.add_argument("--through", metavar="YYYY-MM-DD",
                    help="月中截止：最后一个月只生成到该日（含），模拟滚动写入的当月 CUR")
    # 结构覆盖
    ap.add_argument("--payer", default="123456789012", help="payer 账号（12 位）")
    ap.add_argument("--accounts", type=int, help="linked account 数量（覆盖场景默认拓扑）")
    ap.add_argument("--sp-coverage", type=float, dest="sp_coverage", help="SP 覆盖率 0-1（覆盖场景默认）")
    ap.add_argument("--ri-coverage", type=float, dest="ri_coverage", help="RI 覆盖率 0-1（覆盖场景默认）")
    ap.add_argument("--edp-rate", type=float, dest="edp_rate", help="EDP 折扣率 0-1（覆盖场景默认）")
    ap.add_argument("--no-commitments", action="store_true", dest="no_commitments",
                    help="全 OD：禁用 SP 和 RI")
    ap.add_argument("--support", choices=["business", "enterprise", "developer", "none"],
                    help="Support plan（覆盖场景默认）")
    ap.add_argument("--exclude", help="从场景中排除的 service（csv，如 AmazonElastiCache）")
    ap.add_argument("--regions", help="多 region 分摊（覆盖场景默认），格式 code:weight csv，"
                                      "如 us-east-1:0.5,ap-northeast-1:0.3,eu-west-1:0.2")
    # 事件与粒度
    ap.add_argument("--events", help="事件注入 YAML（spike/new_service/credit），见 events.example.yaml")
    ap.add_argument("--granularity", choices=["daily", "hourly"], default="daily")
    # 其他
    ap.add_argument("--out", default="./out", help="输出根目录")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--validate", metavar="DIR", help="校验模式：对已生成目录跑自检")
    args = ap.parse_args()

    if args.validate:
        cmd_validate(args)
    else:
        if not (args.scenario and (args.target or args.targets) and args.start and args.end):
            ap.error("generate 模式需要 --scenario、--target 或 --targets、--start、--end")
        cmd_generate(args)


if __name__ == "__main__":
    main()
