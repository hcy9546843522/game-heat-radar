# -*- coding: utf-8 -*-
"""
game-heat-radar / daily.py
==========================
「日」是异动判定的最小单位 —— 本模块负责：

  1. 把一天内多轮采集聚合成每款游戏一条**日指标**（当天不同时段的中位数）；
  2. 拿当天日指标与基线日（默认昨天，缺数据时退到最近一个有数据的日）
     以及近 3 日中位参照对比，判定是否真的发生了异动；
  3. 异动结果按天落库 `dark_horse_events`（day / baseline_day 两列标记口径），
     当天重复采集时先删后算，避免同一现象被记成十几条「伪异动」。

为什么必须按天：一轮采集只有几分钟的瞬时切片，推荐位轮换、赛事开播、
大主播上下播都会让分数在 10 分钟内翻倍又回落。按轮对比得到的「飙升」
几乎全是噪声，时间线上会堆满同一款游戏的重复事件。
"""

import statistics
from datetime import datetime

import db

BADGE_LABEL = {
    "surge": "爆发飙升",
    "newcomer": "新面孔空降",
    "breakout": "现象级破圈",
    "cooling": "热度回落",
}

# ---- 日级异动阈值（比轮级宽松，因为日聚合已经把尖峰平滑掉了）----
SURGE_GROWTH_PCT = 30.0        # 对比基线日：日主分涨幅
SURGE_GROWTH_VS_SPAN = 20.0    # 对比近 3 日中位：涨幅（防止本来就在高位）
SURGE_MIN_ROOMS = 20           # 当天须有足够体量，避免小基数翻倍误报
SURGE_TOP_RANK = 60            # 且当天得在榜上前 60

NEWCOMER_BASE_RANK = 80        # 基线日未进 Top 80（或根本没出现）
NEWCOMER_TOP_RANK = 30         # 今天进 Top 30

BREAKOUT_MIN_ROOMS = 25
BREAKOUT_MAX_TOP3 = 0.65
BREAKOUT_GROWTH_PCT = 40.0     # 单机破圈也要有增量，不能天天打标

COOLING_GROWTH_PCT = -30.0     # 日主分跌 30% 以上且排名下滑
COOLING_MIN_DROP_RANKS = 8
# 回落也必须够体量才值得报。没有这道闸，第 130-180 名的冷门游戏半夜下播
# 就会成批触发「热度回落」——小分母上从 0.02% 掉到 0.004% 就是 -80%，
# 但那是下播，不是市场信号。允许「任一天」够格，因为真正的回落常常是
# 从高位（基线日在 Top60 / 房间够多）掉下来。
COOLING_MIN_ROOMS = 20         # 当天或基线日峰值房间数达此值
COOLING_TOP_RANK = 60          # 或至少有一天在榜上前 60

SPAN_DAYS = 3

# 可对齐的时段桶少于这个数 → 结论照给，但必须标注「样本少仅供参考」。
# 1 个桶意味着「同一小时各采过一轮」，能说明问题但极易被单轮噪声带走。
MIN_ALIGNED_HOURS = 2


# ---------------------------------------------------------------- 天切分

def day_key(iso):
    """ISO 时间 → 'YYYY-MM-DD'（按采集时间所在日切分）。"""
    return (iso or "")[:10]


def hour_bucket(iso):
    """ISO 时间 → 0-23 的小时桶，用于同时段对齐。"""
    try:
        return int((iso or "")[11:13])
    except (TypeError, ValueError):
        return None


def snapshots_by_day(snaps):
    """[snapshot...] → [(day, [snap...]), ...]，按天升序。"""
    buckets = {}
    for s in snaps:
        buckets.setdefault(day_key(s["collected_at"]), []).append(s)
    return sorted(buckets.items())


# ---------------------------------------------------------------- 长周期分桶

# 长周期不能直接复用「天」的窗口：一周七天、一月三十天，天级中位数在长跨度上
# 会把曲线压成一团噪声。这里只做**时间切分**，聚合仍然复用 merge_daily ——
# 「一周的中位数先把各天中位数再取中位数」这套口径只允许有一份实现。
BUCKET_KINDS = ("day", "week", "month")
BUCKET_LABEL = {"day": "日", "week": "周", "month": "月"}


def parse_day(day):
    """'YYYY-MM-DD' → date；脏数据返回 None（不能让一条坏行把整页搞崩）。"""
    try:
        return datetime.strptime((day or "")[:10], "%Y-%m-%d").date()
    except (TypeError, ValueError):
        return None


def bucket_key(day, kind="week"):
    """某一天属于哪个时间桶，返回**该桶的起始日**。

    用起始日当键而不是 '2026-W48' 这类标签，有三个好处：字典序天然等于时间序；
    区间端点不用反解；前端直接把起止日拼成「11-24~11-30」给人看。

    周一为一周之始（ISO 8601，与国内周榜习惯一致）。
    """
    if kind == "day":
        return (day or "")[:10]
    d = parse_day(day)
    if d is None:
        return (day or "")[:10]
    if kind == "week":
        start = d.fromordinal(d.toordinal() - d.weekday())
        return start.isoformat()
    return d.replace(day=1).isoformat()


def bucket_bounds(key, kind="week"):
    """桶起始日 → (起, 止) 两个日期字符串（闭区间）。

    止日只用于展示与判定「这个桶是不是还没走完」，不参与计算 ——
    计算永远按实际有数据的天来，缺天不会补值。
    """
    start = parse_day(key)
    if start is None:
        return key, key
    if kind == "day":
        return start.isoformat(), start.isoformat()
    if kind == "week":
        return start.isoformat(), start.fromordinal(
            start.toordinal() + 6).isoformat()
    nxt = (start.replace(day=28).fromordinal(
        start.replace(day=28).toordinal() + 4)).replace(day=1)
    end = nxt.fromordinal(nxt.toordinal() - 1)
    return start.isoformat(), end.isoformat()


def bucket_label(key, kind="week"):
    """桶键 → 给人看的短标签：'11-28' / '11-24~11-30' / '2026-11'。"""
    start, end = bucket_bounds(key, kind)
    if kind == "day":
        return start[5:]
    if kind == "week":
        return start[5:] + "~" + end[5:]
    return start[:7]


def group_days_by_bucket(days, kind="week"):
    """[day...]（升序）→ [(bucket_key, [day...]), ...]（升序）。

    只保留真正有数据的天：空桶不生成，否则长跨度曲线上会插出一串
    「0 热度」的假谷底 —— 那和「这几天没人播」是两回事。
    """
    buckets = {}
    for day in days:
        buckets.setdefault(bucket_key(day, kind), []).append(day)
    return sorted(buckets.items())


def day_snapshot_ids(conn, day):
    """某天的快照 id（升序）。用 substr 走索引前缀，比全表拉回 Python 过滤省。"""
    return [r["id"] for r in conn.execute(
        """SELECT id FROM snapshots
           WHERE substr(collected_at, 1, 10) = ?
           ORDER BY collected_at ASC, id ASC""",
        (day,),
    )]


def previous_days(conn, day, count=SPAN_DAYS):
    """`day` 之前最近 count 个有数据的日（近→远）。"""
    rows = conn.execute(
        """SELECT DISTINCT substr(collected_at, 1, 10) AS d FROM snapshots
           WHERE substr(collected_at, 1, 10) < ?
           ORDER BY d DESC LIMIT ?""",
        (day, int(count)),
    )
    return [r["d"] for r in rows]


# ---------------------------------------------------------------- 同时段对齐

def _scores_by_hour(conn, day):
    """某天 → ({game: {小时: [主分...]}}, {采到的小时桶})。

    小时桶存在的唯一理由：一天里不同时段的绝对人气差几倍（凌晨没人看播、
    晚上黄金档爆满）。跨天直接拿全天中位数相减，会把「采样时段的差异」
    当成「热度的变化」。
    """
    ids = day_snapshot_ids(conn, day)
    if not ids:
        return {}, set()
    q = ",".join("?" * len(ids))
    rows = conn.execute(
        f"""SELECT s.collected_at AS at, g.game_name AS game_name,
                   g.composite_score AS score
            FROM game_metrics g JOIN snapshots s ON s.id = g.snapshot_id
            WHERE g.snapshot_id IN ({q})""",
        ids,
    ).fetchall()
    per, hours = {}, set()
    for r in rows:
        h = hour_bucket(r["at"])
        if h is None:
            continue
        hours.add(h)
        per.setdefault(r["game_name"], {}).setdefault(h, []).append(r["score"] or 0.0)
    return per, hours


def align_pair(conn, day, base_day):
    """把两天对齐到**双方都采到的小时桶**上再取分。

    返回 (cur, base, hours)：
      * hours —— 共用的时段桶（升序）。空集 = 两天采样时段完全不重叠。
      * cur / base —— {game: 该游戏在共有桶内的中位主分}；只在共有桶内有
        采样的游戏才出现，因此某个游戏可能只出现在一边。

    为什么要对齐：同款游戏在 02 点和 13 点的主分能差 3-6 倍（实测「第五人格」
    11.45 → 1.87、「和平精英」3.13 → 13.20）。不对齐就跨天比 = 比时段，不是比热度。
    """
    if not base_day:
        return {}, {}, []
    cur_per, cur_hours = _scores_by_hour(conn, day)
    base_per, base_hours = _scores_by_hour(conn, base_day)
    common = sorted(cur_hours & base_hours)
    if not common:
        return {}, {}, []

    def collapse(per):
        out = {}
        for gname, by_hour in per.items():
            vals = [statistics.median(by_hour[h]) for h in common if h in by_hour]
            if vals:
                out[gname] = round(statistics.median(vals), 4)
        return out

    return collapse(cur_per), collapse(base_per), common


# ---------------------------------------------------------------- 日聚合

def aggregate_day(rows, latest_id=None):
    """一天内多轮采集 → 每款游戏一条日指标。

    口径：
      * avg_score  —— 当天各轮 composite_score 的**中位数**。一天内不同时段人气受
                      推荐位轮换、赛事开播影响波动很大，中位数比均值更能代表「当天常态」，
                      也不会被某一轮尖峰拉偏。
      * peak_rooms —— 当天最高同时开播房间数（反映峰值热度）。
      * avg_rooms  —— 当天平均房间数。
      * top3_ratio —— 中位数，避免单轮个别大主播开播造成集中度假象。
      * samples    —— 当天真正参与聚合的轮数，前端据此标注可信度。

    定性字段（品类 / 是否达标 / 平台覆盖数）取当天最新一轮那一行。
    """
    agg = {}
    for r in rows:
        name = r["game_name"]
        slot = agg.get(name)
        if slot is None:
            slot = agg[name] = {
                "scores": [], "heat_shares": [], "rooms": [], "heats": [], "top3": [],
                "pf": {p: {"rooms": [], "heat": [], "rank": None}
                       for p in db.PLATFORMS},
                "rows": [],
            }
        slot["scores"].append(r["composite_score"] or 0.0)
        # heat_share 可能来自旧库（列为后加的，旧行默认为 0），取不到就当 0
        slot["heat_shares"].append(
            (r["heat_share"] if "heat_share" in r.keys() else 0) or 0.0)
        slot["rooms"].append(int(r["total_rooms"] or 0))
        slot["heats"].append(int(r["total_heat"] or 0))
        slot["top3"].append(r["top3_ratio"] or 0.0)
        for p in db.PLATFORMS:
            pf = slot["pf"][p]
            pf["rooms"].append(int(r[f"{p}_rooms"] or 0))
            pf["heat"].append(int(r[f"{p}_heat"] or 0))
            if r[f"{p}_rank"] is not None:
                pf["rank"] = r[f"{p}_rank"]
        slot["rows"].append(r)

    items = []
    for name, slot in agg.items():
        # 平台兜底分区（其他手游 / 其他网游 …）不是游戏，读了历史库也要滤掉，
        # 否则它会顶掉真实游戏的名次（实测「其他手游」曾排到第 40）。
        if db.is_bucket_name(name):
            continue
        latest_row = None
        if latest_id is not None:
            latest_row = next(
                (x for x in slot["rows"] if x["snapshot_id"] == latest_id), None)
        latest_row = latest_row or slot["rows"][-1]
        items.append({
            "game_name": name,
            "category": latest_row["category"],
            "is_qualified": bool(latest_row["is_qualified"]),
            "avg_score": round(statistics.median(slot["scores"]), 4),
            # 均衡人气指数：各平台内人气份额加权后的百分制，可跨平台直接比
            "avg_heat_share": round(statistics.median(slot["heat_shares"]), 4),
            "peak_rooms": max(slot["rooms"]),
            "avg_rooms": round(sum(slot["rooms"]) / len(slot["rooms"]), 1),
            "rooms": latest_row["total_rooms"],
            "heat": latest_row["total_heat"],
            "top3_ratio": round(statistics.median(slot["top3"]), 4),
            "platform_count": latest_row["platform_count"],
            # 双端：由 db.is_dual_end 的名单派生，不落库（改名单后历史行不该
            # 与读取侧不一致）。前端「类型」列据此显示「手游 · 双端」。
            "dual_end": db.is_dual_end(name, latest_row["category"]),
            # 三个平台各自的品类投票，是采集到的事实，用于解释判定依据。
            # 旧库还没 migrate 时这些列不存在，按 0 处理，不能让整页 500。
            "votes": {
                "single": (latest_row["single_votes"]
                           if "single_votes" in latest_row.keys() else 0) or 0,
                "mobile": (latest_row["mobile_votes"]
                           if "mobile_votes" in latest_row.keys() else 0) or 0,
                "net": (latest_row["net_votes"]
                        if "net_votes" in latest_row.keys() else 0) or 0,
            },
            "platforms": {
                p: {
                    "rooms": int(statistics.median(slot["pf"][p]["rooms"])),
                    "heat": int(statistics.median(slot["pf"][p]["heat"])),
                    "rank": slot["pf"][p]["rank"],
                }
                for p in db.PLATFORMS
            },
            "samples": len(slot["scores"]),
        })
    return items


def build_day_items(conn, day):
    """某一天的日聚合结果（已按榜单口径排好名次）；无数据返回 []。"""
    ids = day_snapshot_ids(conn, day)
    if not ids:
        return []
    q = ",".join("?" * len(ids))
    rows = conn.execute(
        f"SELECT * FROM game_metrics WHERE snapshot_id IN ({q})", ids
    ).fetchall()
    items = aggregate_day(rows, latest_id=ids[-1])
    # 名次按「默认主榜」口径（达标端游 + 达标单机）排，与前端榜单一致；
    # 手游与被过滤单机不参与名次，避免拿两个不同池子的名次互相减。
    picked = [it for it in items
              if it["is_qualified"] and it["category"] in ("pc_online", "pc_single")]
    picked.sort(key=lambda it: (-it["avg_score"], it["game_name"]))
    rank = {}
    for idx, it in enumerate(picked, 1):
        rank[it["game_name"]] = idx

    # 全品类名次：达标游戏（含手游）按同一把尺一起排。
    # 异动雷达要回答的是「这款游戏在整个市场里的位置动了多少」，用主榜口径
    # 会把手游的 rank 留成 None，于是「名次跃升」这一列对手游永远是空的
    # （实测蓝色星原 11-27 第 146 名 → 11-29 第 24 名，却显示不出跃升）。
    pool = [it for it in items if it["is_qualified"]]
    pool.sort(key=lambda it: (-it["avg_score"], it["game_name"]))
    all_rank = {it["game_name"]: i for i, it in enumerate(pool, 1)}

    for it in items:
        it["rank"] = rank.get(it["game_name"])
        it["all_rank"] = all_rank.get(it["game_name"])
    return items


def build_day_briefs(conn, days):
    """多天的「紧凑日指标」：够算名次与单游戏日环比，但不产出完整榜单条目。

    为什么需要它：详情页只想知道**这一只游戏**当天的中位分 / 峰值房间 / 名次，
    而 build_day_items 会把当天整榜（实测 3108~4472 行、630~780 只游戏）聚合成
    完整条目 —— 为 1 只游戏白算了整市场：11-27 单天 252ms、三天合计 557ms，
    占 /api/game 总耗时的 98% 以上。

    口径必须与 build_day_items / aggregate_day 完全一致（已用线上真实库逐只比对
    三天的全部游戏，avg_score / peak_rooms / samples / rank 差异为 0）：
      * avg_score  —— 当天各轮 composite_score 的中位数
      * peak_rooms —— 当天各轮 total_rooms 的最大值
      * samples    —— 当天真正参与聚合的轮数
      * 定性字段（品类 / 是否达标）取当天最后一轮那一行；该轮没有这款游戏时，
        退到当天最后出现的那一行（与 aggregate_day 的 `rows[-1]` 同构，
        所以这里不写 ORDER BY，保持同一个取序）
      * rank       —— 达标且 pc_online/pc_single，按 (-avg_score, game_name) 升序

    返回 {day: {game_name: brief}}；没有数据的日子对应空字典。
    """
    out = {}
    for day in days:
        ids = day_snapshot_ids(conn, day)
        if not ids:
            out[day] = {}
            continue
        latest_id = ids[-1]
        q = ",".join("?" * len(ids))
        rows = conn.execute(
            f"""SELECT snapshot_id, game_name, category, is_qualified,
                       composite_score, total_rooms
                FROM game_metrics WHERE snapshot_id IN ({q})""", ids
        ).fetchall()

        acc = {}
        for r in rows:
            name = r["game_name"]
            slot = acc.get(name)
            if slot is None:
                slot = acc[name] = {"scores": [], "rooms": [], "peak": 0,
                                    "latest": None, "last": r}
            slot["scores"].append(r["composite_score"] or 0.0)
            rooms = int(r["total_rooms"] or 0)
            slot["rooms"].append(rooms)
            if rooms > slot["peak"]:
                slot["peak"] = rooms
            if r["snapshot_id"] == latest_id:
                slot["latest"] = r
            slot["last"] = r

        brief = {}
        for name, slot in acc.items():
            # 平台兜底分区（其他手游 / 其他网游 …）不是游戏，与完整版一样滤掉，
            # 否则它会顶掉真实游戏的名次。
            if db.is_bucket_name(name):
                continue
            row = slot["latest"] or slot["last"]
            brief[name] = {
                "game_name": name,
                "category": row["category"],
                "is_qualified": bool(row["is_qualified"]),
                "avg_score": round(statistics.median(slot["scores"]), 4),
                "peak_rooms": slot["peak"],
                # 日均房间数：算「爆发倍数」时用日均而不是峰值 —— 峰值只要某天
                # 有一个大主播开播就虚高（蓝色星原首日峰值 265 间，中位只有 5 间）。
                # 与 server._rooms_growth 同一口径，AI 归因描述才不会与雷达页打架。
                "avg_rooms": round(sum(slot["rooms"]) / len(slot["rooms"]), 1),
                "samples": len(slot["scores"]),
                "rank": None,
                "all_rank": None,
            }

        picked = [it for it in brief.values()
                  if it["is_qualified"] and it["category"] in ("pc_online", "pc_single")]
        picked.sort(key=lambda it: (-it["avg_score"], it["game_name"]))
        for idx, it in enumerate(picked, 1):
            it["rank"] = idx

        # 全品类名次（含手游）：与 build_day_items 同一口径。异动归因要回答
        # 「这款游戏在整个市场里的位置动了多少」，用主榜口径会把手游的
        # 名次留空（实测蓝色星原 11-27 第 146 → 11-29 第 24 名）。
        pool = [it for it in brief.values() if it["is_qualified"]]
        pool.sort(key=lambda it: (-it["avg_score"], it["game_name"]))
        for idx, it in enumerate(pool, 1):
            it["all_rank"] = idx
        out[day] = brief
    return out


# ---------------------------------------------------------------- 异动判定

def _fmt_day(day):
    return (day or "")[5:] or "—"


def _pct(cur, base):
    if not base:
        return None
    return round((cur - base) / base * 100, 1)


def _fmt_score(v):
    """分数按量级选精度：主分常在小数量级（0.02 / 0.31），
    统一用一位小数会出现「0.0 → 0.0，日主分 +60.3%」这种自相矛盾的文案。"""
    if v is None:
        return "—"
    if abs(v) < 1:
        return f"{v:.3f}"
    if abs(v) < 10:
        return f"{v:.2f}"
    return f"{v:.1f}"


def _mean_median(values):
    vals = [v for v in values if v is not None]
    return statistics.median(vals) if vals else None


def detect_events(day, today_items, base_day, base_items, span_items_by_day=None,
                  aligned=None):
    """当天日指标 vs 基线日 → 异动事件列表。

    每条事件都带上 `day` 与 `baseline_day`，前端时间线据此写明「对比哪天」，
    不会出现一个「+180%」却看不出是跟什么时候比的情况。

    **没有基线日就没有异动**：库里只有这一天时返回空列表。否则第一轮数据会把
    整个 Top 30 都标成「新面孔空降」——那不是异动，那只是还没有历史。

    `aligned`（可选）是同时段对齐后的分数：
        {"cur": {game: score}, "base": {game: score},
         "hours": [小时...], "note": "样本说明文案"}
    给了它，涨幅就按「两边同一批小时桶」算，而不是全天中位数相减 —— 否则
    「昨天采凌晨、今天采中午」会让整榜假飙升/假暴跌（实测差 3-6 倍）。
    名次仍按全天口径，只把最敏感的涨幅换成对齐口径。
    """
    if not base_day or not base_items:
        return []

    base_map = {it["game_name"]: it for it in base_items}
    today_map = {it["game_name"]: it for it in today_items}

    # 近 N 日的中位参照：用于过滤「本来就在跌的日子的反弹」和长期高位噪声
    span = span_items_by_day or {}
    span_scores = {}
    for gname in set(today_map) | set(base_map):
        vals = []
        for d in span:
            it = span[d].get(gname)
            if it is not None:
                vals.append(it["avg_score"])
        if vals:
            span_scores[gname] = _mean_median(vals)

    events = []

    def add(gname, badge, growth, rank_change, reason):
        events.append({
            "game_name": gname,
            "badge_type": badge,
            "growth_rate": growth,
            "rank_change": rank_change,
            "reason_text": reason,
            "day": day,
            "baseline_day": base_day,
        })

    # 同时段对齐结果：有就按同一批小时桶算涨幅，没有再退回全天口径
    al_cur = (aligned or {}).get("cur") or {}
    al_base = (aligned or {}).get("base") or {}
    al_hours = (aligned or {}).get("hours") or []
    al_note = (aligned or {}).get("note") or ""
    align_on = bool(al_hours and al_cur and al_base)

    for it in today_items:
        if not it["is_qualified"] or it["rank"] is None or it["rank"] > 200:
            continue
        gname = it["game_name"]
        cur_score = it["avg_score"]
        cur_rank = it["rank"]
        b = base_map.get(gname)
        base_score = b["avg_score"] if b else None
        base_rank = b["rank"] if b else None
        span_score = span_scores.get(gname)

        # 涨幅：优先「同时段」口径。全天中位数会把采样时段差当成热度差
        # （实测同款游戏凌晨与中午能差 3-6 倍），所以只要两天有共同时段，
        # 就只用共同时段里各自的中位分相减。
        rank_change = (base_rank - cur_rank) if base_rank is not None else None
        aligned_pair = align_on and gname in al_cur and gname in al_base
        if aligned_pair:
            growth = _pct(al_cur[gname], al_base[gname])
            basis = f"同时段 {len(al_hours)} 个" if len(al_hours) > 1 else "同时段 1 个"
            if al_note:
                basis += f"，{al_note}"
            base_desc = (f"对比 {_fmt_day(base_day)}（{basis}："
                         f"{_fmt_score(al_base[gname])} → {_fmt_score(al_cur[gname])}）")
            score_label = "同时段主分"
        else:
            growth = _pct(cur_score, base_score)
            base_desc = (f"对比 {_fmt_day(base_day)}" if base_day else "首日无基线")
            if base_score:
                base_desc += (f"（日主分 {_fmt_score(base_score)} → "
                              f"{_fmt_score(cur_score)}）")
            if align_on:
                # 有共同时段，但这款游戏只在一边的时段里出现 —— 涨幅不可比，
                # 宁可退回全天口径并说明，也不要拿两个不同时段硬算。
                base_desc += "；仅单边时段有采样，按全天口径"
            score_label = "日主分"

        # ① 爆发飙升：相对基线日涨 30%+，且不是从长期高位回落后的正常波动
        if (growth is not None and growth >= SURGE_GROWTH_PCT
                and it["peak_rooms"] >= SURGE_MIN_ROOMS
                and cur_rank <= SURGE_TOP_RANK):
            span_ok = True
            span_note = ""
            if span_score:
                span_growth = _pct(cur_score, span_score)
                span_ok = span_growth is not None and span_growth >= SURGE_GROWTH_VS_SPAN
                # 只有真的拿了几天的数据做参照，才写这句话；
                # 否则会出现「高于近 0 日中位参照」这种自欺欺人的文案。
                span_note = f"；且高于近 {len(span)} 日中位参照"
            if span_ok:
                add(gname, "surge", growth, rank_change,
                    f"{base_desc}，{score_label} +{growth:.1f}%；"
                    f"当天峰值开播 {it['peak_rooms']} 个房间、榜上第 {cur_rank} 名"
                    f"{span_note}")

        # ② 新面孔空降：基线日没进 Top80（或完全没出现），今天进 Top30
        if (cur_rank <= NEWCOMER_TOP_RANK
                and (base_rank is None or base_rank > NEWCOMER_BASE_RANK)):
            if base_rank is None:
                tail = "基线日没有该游戏的开播记录"
            else:
                tail = f"基线日第 {base_rank} 名 → 今天第 {cur_rank} 名"
            add(gname, "newcomer", growth, rank_change,
                f"{base_desc}，{tail}；当天峰值开播 {it['peak_rooms']} 个房间")

        # ③ 现象级单机破圈：多平台 + 足够房间 + 不是单一大主播撑场
        if (it["category"] == "pc_single" and it["platform_count"] >= 2
                and it["peak_rooms"] >= BREAKOUT_MIN_ROOMS
                and (it["top3_ratio"] or 0) < BREAKOUT_MAX_TOP3
                and (growth is None or growth >= BREAKOUT_GROWTH_PCT)):
            add(gname, "breakout", growth, rank_change,
                f"单机破圈：覆盖 {it['platform_count']} 个平台、当天峰值 "
                f"{it['peak_rooms']} 个房间，Top3 集中度仅 "
                f"{(it['top3_ratio'] or 0) * 100:.0f}%；{base_desc}")

        # ④ 热度回落：日主分跌 30%+ 且名次掉 8 位以上（异动不只是涨）
        if (growth is not None and growth <= COOLING_GROWTH_PCT
                and rank_change is not None and rank_change <= -COOLING_MIN_DROP_RANKS):
            # 体量闸：小基数从 0.02% 掉到 0.004% 也是 -80%，但那只是下播。
            # 任一天够体量即可 —— 真回落往往正是「从高位掉下来」。
            base_peak = (b["peak_rooms"] if b else 0) or 0
            if (it["peak_rooms"] >= COOLING_MIN_ROOMS
                    or base_peak >= COOLING_MIN_ROOMS
                    or cur_rank <= COOLING_TOP_RANK
                    or (base_rank is not None and base_rank <= COOLING_TOP_RANK)):
                add(gname, "cooling", growth, rank_change,
                    f"{base_desc}，{score_label} {growth:.1f}%，名次 "
                    f"{base_rank} → {cur_rank}（↓{abs(rank_change)}）")

    events.sort(key=lambda e: (-(e["growth_rate"] or 0), -(e["rank_change"] or 0)))
    return events


def recompute_day_events(conn, day, verbose=False):
    """重算某一天的异动并覆盖落库（当天每轮采集后调用）。

    先删掉该天所有旧事件（含早期版本写下的、day 为空的轮级事件），
    再按「当天 vs 上一个有数据的日」重新判定，保证时间线里一天只有一份结论。
    """
    today_items = build_day_items(conn, day)
    if not today_items:
        return []

    prev = previous_days(conn, day, count=SPAN_DAYS + 1)
    base_day = prev[0] if prev else None
    base_items = build_day_items(conn, base_day) if base_day else []
    span_days = prev[1:SPAN_DAYS + 1] if len(prev) > 1 else []
    span_items = {d: {it["game_name"]: it for it in build_day_items(conn, d)}
                  for d in span_days}

    aligned = None
    skip_reason = None
    if base_day:
        al_cur, al_base, hours = align_pair(conn, day, base_day)
        if hours:
            note = ""
            if len(hours) < MIN_ALIGNED_HOURS:
                note = "样本少仅供参考"
            aligned = {"cur": al_cur, "base": al_base,
                       "hours": hours, "note": note}
        else:
            # 两天采样时段完全不重叠（如昨天只采凌晨、今天只采中午）：
            # 这不是「样本少」，是**根本不可比**。任何涨幅都只是在比时段，
            # 放弃判定 —— 否则会产出一批看起来有日级依据的假异动。
            # 注意不能在这里直接 return：那样会跳过下面的「先删旧事件」，
            # 上一轮写下的假异动会继续留在时间线上。
            skip_reason = f"采样时段与 {base_day} 无重叠"

    if skip_reason:
        events = []
        if verbose:
            print(f"[异动] {day}：{skip_reason}，跳过判定")
    else:
        events = detect_events(day, today_items, base_day, base_items, span_items,
                               aligned=aligned)

    ids = day_snapshot_ids(conn, day)
    if ids:
        q = ",".join("?" * len(ids))
        conn.execute(
            f"DELETE FROM dark_horse_events WHERE day=? OR snapshot_id IN ({q})",
            [day] + ids,
        )
    else:
        conn.execute("DELETE FROM dark_horse_events WHERE day=?", (day,))
    if not events:
        return []

    # 事件挂在当天最后一轮快照上（便于追溯是哪一轮写入的），但语义是天级
    last_id = ids[-1] if ids else None
    last_at = conn.execute(
        "SELECT collected_at FROM snapshots WHERE id=?", (last_id,)
    ).fetchone()
    detected_at = last_at["collected_at"] if last_at else datetime.now().isoformat()
    for ev in events:
        ev["detected_at"] = detected_at
        ev["baseline_day"] = base_day
    db.insert_dark_horses(conn, last_id, events)

    if verbose:
        print(f"[异动] {day}：{len(events)} 条（基线 {base_day or '无'}）")
    return events


if __name__ == "__main__":
    import sys

    db.init_db()
    with db.connect() as c:
        days = [r["d"] for r in c.execute(
            "SELECT DISTINCT substr(collected_at,1,10) d FROM snapshots ORDER BY d")]
        for d in days:
            evs = recompute_day_events(c, d, verbose=True)
            for e in evs[:8]:
                print(f"  {e['badge_type']:<9} {e['game_name']:<12} "
                      f"{e['growth_rate']}% {e['reason_text'][:60]}")
        print(f"共 {len(days)} 天已重算", file=sys.stderr)