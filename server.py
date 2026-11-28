#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
game-heat-radar / server.py
===========================
FastAPI 后端：读 data/radar.db 出榜，托管 static/ 前端，提供手动采集触发。

接口：
  GET  /api/rankings?period=&category=   榜单（多周期聚合 + 升降 + 徽章 + sparkline）
  GET  /api/timeline                     黑马事件流 + 焦点卡片
  GET  /api/game/{game_name}             单游戏深度档案
  POST /api/collect/trigger              异步触发一轮安全采集（防重入）
  GET  /api/collect/status               采集进度（前端轮询用）

用法：
    python server.py [--port 8765] [--host 127.0.0.1]
"""

import math
import os
import statistics
import sys
import threading
import traceback
from datetime import datetime, timedelta

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

import ai_analyst
import daily
import db
import scheduler

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

PERIODS = ("realtime", "today", "yesterday", "7d", "30d", "year")
PERIOD_DAYS = {"7d": 7, "30d": 30, "year": 365}
DAY_PERIODS = ("today", "yesterday")
CATEGORIES = ("default", "pc_online", "pc_single", "mobile", "unqualified")
# 徽章文案只允许一份实现：daily.py 是异动的定义方，server 只做展示。
BADGE_LABEL = daily.BADGE_LABEL
SPARK_DAYS = 7

app = FastAPI(title="游戏热度雷达", version="2.0")


# ---------------------------------------------------------------- 工具

def parse_time(iso):
    try:
        return datetime.fromisoformat(iso)
    except (TypeError, ValueError):
        return None


WINDOW_RULES = {
    "score": ("日榜/周榜按天聚合：一天内多轮采集先取中位数（代表当天常态，"
              "不被某一轮尖峰拉偏），跨天再取各天中位数的中位数；"
              "峰值房间取窗口内最高。实时榜只看最新一轮"),
    "filter": "单机：总房间≥20 且覆盖≥2 平台，否则归入冷门单机",
    "delta": ("升降一律按「天」对比：今天 vs 上一个有数据的自然日"
              "（实时榜对比上一轮采集）。涨幅只取两天都采到的小时桶对齐后比较，"
              "避免「昨天采凌晨、今天采中午」把时段差当成热度差；"
              "时段完全不重叠时不判定异动。基线里被过滤规则剔除的游戏"
              "不算「新面孔」，只算「达标回归」"),
}


def window_bounds(snaps, period):
    """以最新快照为基准点回落窗口，避免数据是历史采集时按 now 算空集。

    today / yesterday 是「自然日」闭开区间 [start, end)，其余按天数回溯。
    """
    latest = snaps[-1]
    base = parse_time(latest["collected_at"]) or datetime.now()
    if period == "realtime":
        return [latest], base
    day0 = base.replace(hour=0, minute=0, second=0, microsecond=0)
    if period == "today":
        start, end = day0, None
    elif period == "yesterday":
        start, end = day0 - timedelta(days=1), day0
    else:
        start, end = base - timedelta(days=PERIOD_DAYS[period]), None
    picked = [s for s in snaps
              if (lambda t: t >= start and (end is None or t < end))(
                  parse_time(s["collected_at"]) or base)]
    return (picked or ([] if period == "yesterday" else [latest])), base


def match_category(row, category):
    """category 筛选：default = 达标端游 + 达标单机；unqualified = 被过滤的冷门单机。"""
    cat = row["category"]
    qualified = bool(row["is_qualified"])
    if category == "default":
        return qualified and cat in ("pc_online", "pc_single")
    if category == "unqualified":
        return not qualified
    return cat == category and qualified


# 日切分与日聚合的口径只允许有一份实现（daily.py），否则「榜单里的当天」
# 和「黑马判定里的当天」会慢慢漂成两套数字。
day_key = daily.day_key
snapshots_by_day = daily.snapshots_by_day
aggregate_day = daily.aggregate_day


def merge_daily(per_day):
    """{day: [日 item...]} → 跨天合并后的 item 列表。

    跨天不再简单相加，而是**先按天定性、再跨天取中位数**：
      * avg_score  —— 各天日主分的中位数；这样某天采集次数多也不会放大权重。
      * peak_rooms —— 各天峰值的最大值（窗口内最高同时开播）。
      * samples    —— 各天轮数之和；days —— 真正参与的天数。
    单天时中位数退化为该天原值，realtime / today / yesterday 直接复用这条路径。
    """
    acc = {}
    for day in sorted(per_day):
        for it in per_day[day]:
            slot = acc.get(it["game_name"])
            if slot is None:
                slot = acc[it["game_name"]] = {
                    "scores": [], "heat_shares": [], "peaks": [], "top3": [],
                    "samples": 0, "days": 0, "latest": it,
                    "platforms": {p: {"rooms": [], "heat": [], "rank": None}
                                  for p in db.PLATFORMS},
                }
            slot["scores"].append(it["avg_score"])
            slot["heat_shares"].append(it.get("avg_heat_share") or 0.0)
            slot["peaks"].append(it["peak_rooms"])
            slot["top3"].append(it["top3_ratio"])
            slot["samples"] += it["samples"]
            slot["days"] += 1
            slot["latest"] = it
            for p in db.PLATFORMS:
                pf = slot["platforms"][p]
                pf["rooms"].append(it["platforms"][p]["rooms"])
                pf["heat"].append(it["platforms"][p]["heat"])
                if it["platforms"][p]["rank"] is not None:
                    pf["rank"] = it["platforms"][p]["rank"]

    out = []
    for name, slot in acc.items():
        latest = slot["latest"]
        out.append({
            "game_name": name,
            "category": latest["category"],
            "is_qualified": latest["is_qualified"],
            "avg_score": round(statistics.median(slot["scores"]), 4),
            # 均衡人气指数（百分制）：跨平台可比，见 collector.merge_cross_platform
            "avg_heat_share": round(statistics.median(slot["heat_shares"]), 4),
            "peak_rooms": max(slot["peaks"]),
            "rooms": latest["rooms"],
            "heat": latest["heat"],
            "top3_ratio": round(statistics.median(slot["top3"]), 4),
            "platform_count": latest["platform_count"],
            # 双端由名单派生，见 db.is_dual_end；前端「类型」列据此显示
            "dual_end": db.is_dual_end(name, latest["category"]),
            # 三平台品类投票（采集到的事实），前端用来解释判定依据
            "votes": latest.get("votes"),
            "platforms": {
                p: {
                    "rooms": int(statistics.median(slot["platforms"][p]["rooms"])),
                    "heat": int(statistics.median(slot["platforms"][p]["heat"])),
                    "rank": slot["platforms"][p]["rank"],
                }
                for p in db.PLATFORMS
            },
            "samples": slot["samples"],
            "days": slot["days"],
        })
    return out


def load_daily_items(conn, snaps_subset):
    """[snapshot...] → (跨天合并 items, 参与的日期列表)。"""
    if not snaps_subset:
        return [], []
    per_day = {}
    for day, day_snaps in snapshots_by_day(snaps_subset):
        ids = [s["id"] for s in day_snaps]
        q = ",".join("?" * len(ids))
        rows = conn.execute(
            f"SELECT * FROM game_metrics WHERE snapshot_id IN ({q})", ids
        ).fetchall()
        per_day[day] = aggregate_day(rows, latest_id=ids[-1])
    return merge_daily(per_day), sorted(per_day)


def rank_map(items, category):
    """对一批 item 重放与榜单同口径的筛选与排序 → {game_name: 名次}。

    基线排名必须与当前 category 同口径，否则「单机榜第 1」会去减全榜第 7，
    算出并不存在的跃升。
    """
    picked = [it for it in items if match_category(it, category)]
    picked.sort(key=lambda it: (-it["avg_score"], it["game_name"]))
    return {it["game_name"]: idx for idx, it in enumerate(picked, 1)}


def badge_map(conn, snapshot_ids):
    """{game_name: 最新徽章事件}"""
    if not snapshot_ids:
        return {}
    q = ",".join("?" * len(snapshot_ids))
    rows = conn.execute(
        f"""SELECT * FROM dark_horse_events
            WHERE snapshot_id IN ({q})
            ORDER BY detected_at ASC, id ASC""",
        list(snapshot_ids),
    ).fetchall()
    out = {}
    for r in rows:
        # 同类徽章保留最新一条
        out[r["game_name"]] = {
            "type": r["badge_type"],
            "label": BADGE_LABEL.get(r["badge_type"], r["badge_type"]),
            "growth_rate": r["growth_rate"],
            "rank_change": r["rank_change"],
            "reason": r["reason_text"],
            "detected_at": r["detected_at"],
        }
    return out


def sparkline_map(conn, game_names):
    """最近 N 个自然日的综合分走势 → ({game_name: [score|null, ...]}, [day, ...])

    按**天**而不是按轮次取样：一天内多次采集先取中位数，避免同一天被重复计成
    多个点、把横轴压扁。某天完全没有该游戏的房间时记 ``None``（前端渲染成断点），
    绝不能填 0 —— 0 会被读成「热度崩盘」，与本轮未开播是两回事。
    """
    if not game_names:
        return {}, []
    snaps = conn.execute(
        "SELECT id, collected_at FROM snapshots ORDER BY collected_at ASC, id ASC"
    ).fetchall()
    if not snaps:
        return {}, []
    by_day = snapshots_by_day(snaps)
    days = [d for d, _v in by_day][-SPARK_DAYS:]
    keep = set(days)
    day_ids = {d: [s["id"] for s in v] for d, v in by_day if d in keep}
    all_ids = [sid for d in days for sid in day_ids[d]]
    if not all_ids:
        return {}, []
    q = ",".join("?" * len(all_ids))
    rows = conn.execute(
        # game_metrics 没有 collected_at（那是 snapshots 的列），
        # 日期一律通过 sid_day 从 snapshot_id 反查。
        f"""SELECT snapshot_id, game_name, composite_score
            FROM game_metrics WHERE snapshot_id IN ({q})""",
        all_ids,
    ).fetchall()
    sid_day = {sid: d for d, ids in day_ids.items() for sid in ids}
    # {game: {day: [score...]}}
    buckets = {}
    for r in rows:
        d = sid_day.get(r["snapshot_id"])
        if d is None:
            continue
        buckets.setdefault(r["game_name"], {}).setdefault(d, []).append(
            r["composite_score"] or 0.0)
    out = {}
    for name in game_names:
        per_day = buckets.get(name)
        if not per_day:
            continue
        out[name] = [
            round(statistics.median(per_day[d]), 3) if per_day.get(d) else None
            for d in days
        ]
    return out, days


# ---------------------------------------------------------------- /api/rankings

@app.get("/api/rankings")
def api_rankings(
    period: str = Query("realtime"),
    category: str = Query("default"),
    limit: int = Query(200, ge=10, le=600),
):
    if period not in PERIODS:
        raise HTTPException(400, f"period 必须是 {PERIODS} 之一")
    if category not in CATEGORIES:
        raise HTTPException(400, f"category 必须是 {CATEGORIES} 之一")

    with db.connect() as conn:
        snaps = conn.execute(
            "SELECT * FROM snapshots ORDER BY collected_at ASC, id ASC"
        ).fetchall()
        if not snaps:
            return JSONResponse({
                "meta": {"empty": True},
                "period": period, "category": category, "rows": [],
            })

        win, base = window_bounds(snaps, period)
        if not win:
            return {
                "meta": {"empty": False, "no_data": True, "period": period,
                         "collected_at": snaps[-1]["collected_at"],
                         "snapshot_count": len(snaps),
                         "message": "该周期还没有采集数据（昨天暂无记录）"},
                "period": period, "category": category, "count": 0, "rows": [],
            }
        win_ids = [s["id"] for s in win]

        # ---- 当前窗口的指标 ----
        if period == "realtime":
            # 实时榜只用最新一轮：取单轮 delta 里已经算好的环比，口径与库中一致
            q = ",".join("?" * len(win_ids))
            rows = conn.execute(
                f"SELECT * FROM game_metrics WHERE snapshot_id IN ({q})", win_ids
            ).fetchall()
            items = aggregate_day(rows, latest_id=win_ids[-1])
            window_days = [day_key(win[-1]["collected_at"])]
        else:
            items, window_days = load_daily_items(conn, win)

        # ---- 基线排名：先按天、再退到窗口内首日 ----
        # 日榜/周榜的基线也必须是「一整天的聚合」，否则每天采集次数不同会让
        # 名次对比失真（今天 8 轮 vs 昨天 2 轮）。
        base_rank, baseline_info = {}, None
        win_start = win[0]["collected_at"]
        prior = [s for s in snaps if s["collected_at"] < win_start]
        if period == "realtime":
            if prior:
                baseline_info = {"scope": "prev-round",
                                 "snap": prior[-1],
                                 "label": prior[-1]["collected_at"]}
                base_items = conn.execute(
                    "SELECT * FROM game_metrics WHERE snapshot_id=?",
                    (prior[-1]["id"],)).fetchall()
                base_rank = rank_map(aggregate_day(base_items), category)
        elif prior:
            # 取窗口之前最近一整天（不是随机一轮）作为对比基准
            prev_day = day_key(prior[-1]["collected_at"])
            prev_snaps = [s for s in prior if day_key(s["collected_at"]) == prev_day]
            base_items, _ = load_daily_items(conn, prev_snaps)
            base_rank = rank_map(base_items, category)
            baseline_info = {"scope": "prev-day", "day": prev_day,
                             "label": prev_day, "snap": prev_snaps[-1]}
        if not base_rank and len(window_days) >= 2:
            # 窗口内还有更早的天：用首日当周期内基准，避免「无基线 → 全榜 NEW」
            first_day = window_days[0]
            first_snaps = [s for s in win if day_key(s["collected_at"]) == first_day]
            cur_day_items, _ = load_daily_items(conn, first_snaps)
            base_rank = rank_map(cur_day_items, category)
            baseline_info = {"scope": "window-start", "day": first_day,
                             "label": first_day,
                             "snap": first_snaps[-1] if first_snaps else None}
        # 基线里「有房间但不达标被过滤」的游戏，不能算「新面孔空降」：
        # 它一直在播，只是当时没过阈值。这类单独标记出来。
        base_all = set()
        if baseline_info:
            bsnaps = ([baseline_info["snap"]] if baseline_info["scope"] == "prev-round"
                      else [s for s in snaps
                            if day_key(s["collected_at"]) == baseline_info.get("day")])
            if bsnaps:
                ids = [s["id"] for s in bsnaps]
                qq = ",".join("?" * len(ids))
                for r in conn.execute(
                        f"SELECT game_name FROM game_metrics WHERE snapshot_id IN ({qq})",
                        ids):
                    base_all.add(r["game_name"])

        # ---- 当前池必须先按 category 过滤，再排序编号 ----
        # 漏这一步会让「本榜第 N」去减「另一个池里的第 M 名」：
        # 基线 base_rank 走的是 rank_map(items, category)（带过滤），而 items
        # 之前没过滤，于是 default 榜里混进手游与未达标单机、名次被顶高，
        # 端游的 rank_delta 全变成虚假负数。实测线上 200 行里混了 68 个手游、
        # 40 个未达标单机，95 行 rank_delta 为负。
        items = [it for it in items if match_category(it, category)]

        items.sort(key=lambda x: (-x["avg_score"], x["game_name"]))
        # 没有任何可比基线（库里只有这一天）时，全榜既不是「新面孔」也不是黑马：
        # 那不是异动，只是还没有历史 —— 与日级异动判定保持同一口径，
        # 否则第一天采集会把整张榜刷成 NEW。
        has_base = bool(base_rank)
        for idx, it in enumerate(items, 1):
            it["rank"] = idx
            br = base_rank.get(it["game_name"])
            it["rank_delta"] = (br - idx) if br is not None else None
            # 基线出现过、但当时不在本榜口径内 → 不是「新面孔」，是「达标回归」
            promoted = has_base and br is None and it["game_name"] in base_all
            it["is_new"] = has_base and br is None and not promoted
            it["is_promoted"] = promoted
            it["is_black_horse"] = (
                br is not None and br - idx >= 20) or bool(it["is_new"] and idx <= 40)

        items = items[:limit]
        names = [it["game_name"] for it in items]
        badges = badge_map(conn, win_ids)
        sparks, spark_days = sparkline_map(conn, names)
        for it in items:
            it["badge"] = badges.get(it["game_name"])
            it["sparkline"] = sparks.get(it["game_name"]) or []

        latest = snaps[-1]
        earliest = snaps[0]
        days = len(snapshots_by_day(snaps))
        meta = {
            "empty": False,
            "collected_at": latest["collected_at"],
            "collected_at_display": latest["collected_at"][:19].replace("T", " "),
            "requests": latest["requests"],
            "duration_sec": latest["duration_sec"],
            "total_rooms": latest["total_rooms"],
            "total_games": latest["total_games"],
            "main_count": latest["main_count"],
            "filtered_count": latest["filtered_count"],
            "snapshot_count": len(snaps),
            "days_accumulated": max(days, 1),
            "window_snapshots": len(win),
            "window_days": len(window_days),
            "window_start": win[0]["collected_at"],
            "window_end": win[-1]["collected_at"],
            "baseline": baseline_info["label"] if baseline_info else None,
            "baseline_scope": baseline_info["scope"] if baseline_info else None,
            "spark_days": spark_days,
            "period_mode": "realtime" if period == "realtime" else "daily",
            "rules": {
                "score": ("日榜/周榜按天聚合：一天内多轮采集先取中位数（代表当天常态，"
                          "不被某一轮尖峰拉偏），跨天再取各天中位数的中位数；"
                          "峰值房间取窗口内最高。实时榜只看最新一轮"),
                "filter": "单机：总房间≥20 且覆盖≥2 平台，否则归入冷门单机",
                "delta": ("升降一律按「天」对比：今天 vs 上一个有数据的自然日"
                          "（实时榜对比上一轮采集）。涨幅只取两天都采到的小时桶"
                          "对齐后比较，避免「昨天采凌晨、今天采中午」把时段差"
                          "当成热度差；时段完全不重叠时不判定异动。基线里被过滤"
                          "规则剔除的游戏不算「新面孔」，只算「达标回归」"),
            },
        }
        return {"meta": meta, "period": period, "category": category,
                "count": len(items), "rows": items}


# ---------------------------------------------------------------- /api/timeline

@app.get("/api/timeline")
def api_timeline(limit: int = Query(120, ge=1, le=600)):
    with db.connect() as conn:
        snaps = conn.execute(
            "SELECT * FROM snapshots ORDER BY collected_at ASC, id ASC"
        ).fetchall()
        if not snaps:
            return {"events": [], "focus": [], "meta": {"empty": True}}

        # 事件是天级结论，不能再按「最近 40 轮快照」裁剪：一天可能采几十轮，
        # 事件却挂在当天最后一轮上，按轮裁剪会把早几天的事件整段剪掉。
        #
        # 排序必须按「值得看的程度」，不能按 id：事件是先按 growth_rate 降序
        # 生成再按序入库的，cooling 是负值所以垫底、id 最大；用 id DESC 就会把
        # 垫底的冷却事件翻到列表最顶部 —— 实测顶部整屏都是第 130-180 名游戏
        # 半夜下播的「热度回落」，真正该看的爆发与新面孔反而沉在下面。
        # 现在：日期新的在前；同一天内正向异动（爆发/新面孔/破圈）优先，
        # 冷却后排；同类再按变化幅度绝对值从大到小。
        events = conn.execute(
            """SELECT * FROM dark_horse_events
               ORDER BY COALESCE(day, substr(detected_at,1,10)) DESC,
                        CASE badge_type
                          WHEN 'surge' THEN 0
                          WHEN 'newcomer' THEN 1
                          WHEN 'breakout' THEN 2
                          WHEN 'cooling' THEN 3
                          ELSE 4 END ASC,
                        ABS(COALESCE(growth_rate, 0)) DESC,
                        detected_at DESC, id DESC LIMIT ?""",
            (limit,),
        ).fetchall()

        rows = []
        for e in events:
            # 历史事件表里可能还留着「其他手游」这类平台兜底分区（它们是
            # 一堆游戏的合集）。读取侧统一滤掉，与榜单/雷达保持同一口径。
            if db.is_bucket_name(e["game_name"]):
                continue
            rows.append({
                "detected_at": e["detected_at"],
                "day": e["day"] or (e["detected_at"] or "")[:10],
                "baseline_day": e["baseline_day"],
                "game_name": e["game_name"],
                "badge_type": e["badge_type"],
                "badge_label": BADGE_LABEL.get(e["badge_type"], e["badge_type"]),
                "growth_rate": e["growth_rate"],
                "rank_change": e["rank_change"],
                "reason": e["reason_text"],
                "snapshot_id": e["snapshot_id"],
            })

        # 焦点卡片：取「最新一个有异动的自然日」里涨幅/名次跃升最猛的 3 条
        latest_day = rows[0]["day"] if rows else None
        focus = sorted(
            [r for r in rows if r["day"] == latest_day],
            key=lambda r: (-(r["growth_rate"] or 0), -(r["rank_change"] or 0)),
        )[:3]

        by_day = daily.snapshots_by_day(snaps)
        latest = snaps[-1]
        meta = {
            "empty": False,
            "collected_at": latest["collected_at"],
            "snapshot_count": len(snaps),
            "days_accumulated": len(by_day),
            "event_days": len({r["day"] for r in rows}),
            "event_total": len(rows),
            "latest_event_day": latest_day,
            # 时间线为空的真实原因：只有一天数据时不是「没异动」，是「还没得比」
            "baseline_available": len(by_day) >= 2,
        }
        return {"meta": meta, "focus": focus, "events": rows}


# ---------------------------------------------------------------- /api/movers

# 异动雷达的判定线。分数本身就是百分制份额，所以「绝对增量（百分点）」比
# 涨幅百分比稳：小分母上 0.01 → 0.15 会显示成 +1400%，但它对榜单毫无意义。
MIN_DELTA_PP = 0.2          # 净变化或单日跃升达到此值才进榜
LOW_BASE_SCORE = 0.3        # 起点分低于此值：涨幅只反映小分母，排序降权
MOVER_EVENT_SPAN = 30       # 聚合「最近一次异动」时回看的自然日数

# 雷达页的三种排序轴。为什么不是只有一种，见 _burst_ratio 的注释：
# 绝对增量与相对倍数回答的是两个不同的问题，一个加权分必然偏袒一方。
#   burst     —— 体量爆发倍数（谁相对自己长得最猛），默认
#   intensity —— 综合强度（份额 55% + 名次 35% + 倍数 10%）
#   share     —— 纯份额净变化（谁对全网热度的绝对贡献涨得最多）
#
# 默认用 burst 而不是 intensity：雷达页要回答「哪款游戏本身动得最剧烈」。
# intensity 把份额绝对增量配了 55% 权重，等于把「基数大」当成「动得猛」——
# 第五人格 1.9%→5.5% 拿走第一名，可房间只涨 2.3 倍；蓝色星原房间从 4 间
# 涨到 261 间（×6.9）、全品类名次 146→24（从「几乎没人播」到榜上第 24），
# 这种从无到有的跳变才该最先被看到。份额增量仍保留为可选轴，供想看
# 「谁对大盘贡献涨得最多」时切换。
MOVER_SORTS = ("burst", "intensity", "share")

# 「异动强度」三个信号各自的满分刻度。分数本身就是百分制份额，所以要判断
# 一次异动有多剧烈，不能只看份额差 —— 从 0.04% 涨到 0.85%（×22）和从 1.9%
# 涨到 5.5%（×2.9）都是 +0.8~3.6 个百分点，但前者是「从无到有」。
INTENSITY_SHARE_FULL = 5.0   # 份额变化达 5 个百分点即视为满分
INTENSITY_RANK_FULL = 200    # 全品类名次跃升 200 位即视为满分
INTENSITY_ROOM_FULL = 64     # 房间数涨 64 倍即视为满分
# 权重：份额变化是主信号，名次跃升说明「市场位置真的变了」，房间增长只用来
# 验证体量真实性（区分「真崛起」与「小分母抖动」）。
INTENSITY_W = (0.55, 0.35, 0.10)
# 判定「体量真实增长」的门槛：末态至少这么多房间，且相比起点至少翻这么多倍。
# 满足则即使起点分极低也不算小基数 —— 实测「蓝色星原：旅谣」起点 4 间房、
# 末态 261 间、全品类名次 146 → 24，这是真爆发，不该因为 0.0386 的起点分
# 被降到榜尾。
VOLUME_REAL_ROOMS = 100
VOLUME_REAL_GROWTH = 3.0


def _day_deltas(series):
    """相邻两日（都存在时）的增量 pp → [(后一日的下标, delta)]。

    中间缺一天就断开，不拿隔天差值冒充日环比 —— 那会把「隔天涨了」记成
    「昨天涨了」，起跳日就会指错。
    """
    out = []
    for i in range(1, len(series)):
        prev, cur = series[i - 1], series[i]
        if prev is None or cur is None:
            continue
        out.append((i, round(cur - prev, 4)))
    return out


def _volume_real(item):
    """低起点分是否其实是「真崛起」，而不是小分母抖动。

    起点分低（< 0.3）说明这款游戏在窗口首日几乎没人播，此时百分比会爆表
    （实测明日方舟 +12144%）。但「几乎没人播 → 有人播」本身就是最强的异动，
    不该一律降权。用两条独立的体量证据判断：

      * 日均房间从很小涨到 VOLUME_REAL_ROOMS 以上，且翻 VOLUME_REAL_GROWTH 倍；
      * 全品类名次跃升达到 INTENSITY_RANK_FULL 的一半以上。

    任一成立即认为体量真实增长。为什么不用峰值房间：峰值只要某天有一个
    大主播开播就虚高（蓝色星原首日峰值 265 间，中位只有 5 间），拿它算
    增长会得出「体量没变」的错误结论。
    """
    s_rooms = item.get("start_avg_rooms") or 0
    e_rooms = item.get("end_avg_rooms") or 0
    if (e_rooms >= VOLUME_REAL_ROOMS
            and (s_rooms * VOLUME_REAL_GROWTH <= e_rooms or s_rooms <= 1)):
        return True
    s_rank, e_rank = item.get("start_rank"), item.get("end_rank")
    if s_rank and e_rank and (s_rank - e_rank) >= INTENSITY_RANK_FULL / 2:
        return True
    return False


def _rooms_growth(item):
    """日均房间数倍数（末态 / 起点）。算不出来时返回 None。

    为什么用日均而不是峰值：峰值只要某天有一个大主播开播就虚高（蓝色星原
    11-27 峰值 265 间，当天中位只有 4~9 间），拿它算增长会得出「体量没变」
    的错误结论。与 _volume_real 同一口径。

    起点不足 1 间时返回 None 而不是 e/1：从 0 间到 261 间不是「261 倍」，
    那是「从无到有」，用倍数描述会造出一个并不存在的量级。
    """
    s = item.get("start_avg_rooms") or 0
    e = item.get("end_avg_rooms") or 0
    if s < 1 or e <= 0:
        return None
    return round(e / s, 2)


def _burst_ratio(item):
    """爆发倍数（排序轴 burst 用）：体量长大倍数与名次跃升里取更强的那个。

    为什么不直接拿 _rooms_growth 排：房间数是分平台去重后的开播间数，一局
    多平台联播、或某主播带起一波跟播，都会让它在一天内跳变；名次则是全品类
    排位，天然把跨平台体量都算进去了。两者都可能失真，所以取较大者 ——
    只要任一维度证明「它真的从边缘挪到了中心」，就算爆发，这也是 _volume_real
    的判定逻辑。返回 None 表示两个维度都没能证明。

    注意这是**排序辅助**，不是要替代 delta_pp：它没有量纲，不能读成百分比。
    """
    growth = _rooms_growth(item)
    s_rank, e_rank = item.get("start_rank"), item.get("end_rank")
    rank_fold = None
    if s_rank and e_rank and e_rank > 0:
        rank_fold = round(s_rank / e_rank, 2)
    cands = [v for v in (growth, rank_fold) if v is not None]
    return max(cands) if cands else None


def _intensity(item):
    """异动强度 0~100：份额变化 + 名次跃升 + 体量增长，三个信号加权。

    为什么不能只按份额差排：从 0.04% 涨到 0.85%（×22）和从 1.9% 涨到 5.5%
    （×2.9）都是几个百分点，但前者是「从无到有」，在榜单上的意义完全不同。
    份额差本身也丢失了基数的信息，所以补两个正交信号：名次说明市场位置真的
    动了，房间倍数说明体量真的长出来了。

    每项先压到 0~1 再加权，避免任一维度量纲过大吞掉其他两个。

    这个分数是「一把尺子」，必然偏袒某一类异动：份额权重占 55%，所以大基数
    上涨（第五人格 1.9%→5.5%）会压过小基数爆发（蓝色星原 0.04%→0.85%）。
    这不是算法缺陷，而是任何单一分数都躲不掉的选择 —— 所以 /api/movers 另外
    提供 share 与 burst 两个纯单维度排序轴，让读者自己切，而不是被一个隐式
    权重说服。
    """
    share = max(abs(item.get("delta_pp") or 0),
                abs(item.get("surge_delta_pp") or 0))
    s_share = min(1.0, share / INTENSITY_SHARE_FULL)

    s_rank, e_rank = item.get("start_rank"), item.get("end_rank")
    rank_rise = max(0, (s_rank or 0) - (e_rank or 0)) if (s_rank and e_rank) else 0
    s_rank_score = min(1.0, rank_rise / INTENSITY_RANK_FULL)

    s_rooms = item.get("start_avg_rooms") or 0
    e_rooms = item.get("end_avg_rooms") or 0
    # 首日完全没有开播记录时把起点当作 1，让「从 0 到有」也能算出增长倍数
    growth = (e_rooms / s_rooms) if s_rooms > 0 else float(e_rooms)
    # log2 压缩：涨 2 倍记 1、4 倍记 2、64 倍记满分，避免倍数爆表主导排序
    s_room_score = min(1.0, math.log2(max(growth, 1.0)) / math.log2(INTENSITY_ROOM_FULL))

    w = INTENSITY_W
    return round(100 * (w[0] * s_share + w[1] * s_rank_score + w[2] * s_room_score), 2)


@app.get("/api/movers")
def api_movers(days: int = Query(7, ge=2, le=30),
               min_delta: float = Query(MIN_DELTA_PP, ge=0, le=100),
               limit: int = Query(60, ge=1, le=200),
               sort: str = Query("burst")):
    """最近 N 天异动雷达：不只「今天 vs 昨天」，而是整段窗口内谁动过。

    sort 有三个取值，对应三个互不等价的问题：
      burst（默认）    —— 体量/名次倍数，回答「谁相对自己的起点长得最猛」；
      intensity       —— 综合加权，一把尺子，回答「谁的异动最值得看」；
      share           —— 纯份额净变化，回答「谁对全网热度的绝对贡献涨得最多」。

    为什么不合并成一个分数：绝对增量与相对倍数会给出相反的排名。实测同一窗口
    里第五人格 +3.64 个百分点（1.9%→5.5%，大盘上涨）压过蓝色星原 +0.81
    个百分点（0.04%→0.85%，但房间 ×6.9、名次 146→24）。两者都是真信息，
    一个加权系数只是在替你选择看哪个；给三个轴让人自己切，比藏一个隐式权重诚实。

    与 /api/timeline 的分工：
      * timeline 只记「相邻两日」的突变，是一条逐日流水。今天没看，明天那条
        事件就沉到列表下面 —— 这正是「当天没空看就错过」的根源。
      * movers 把窗口里每天都算一遍，回答逐日流水答不上的三件事：
        ① 累计位移：首日 vs 末日（每天 +15% 的慢热，日环比永远够不到 30%）；
        ② 起跳日：窗口内单日跃升最猛的是哪天、距今几天。起跳后已回落的
           游戏净变化可能接近 0，但它确实动过，不能从视野里消失；
        ③ 持续性：涨了几天 / 跌了几天 / 连续同向几天，用来区分「一次脉冲」
           和「一段趋势」。

    窗口的「末日」取库里最后一个有数据的自然日，不是系统日期：刚过零点或
    当天还没采集时，整张榜不该莫名其妙空掉。
    """
    if sort not in MOVER_SORTS:
        raise HTTPException(400, "sort 必须是 " + " / ".join(MOVER_SORTS) + " 之一")
    with db.connect() as conn:
        all_days = [r["d"] for r in conn.execute(
            """SELECT DISTINCT substr(collected_at, 1, 10) AS d
               FROM snapshots ORDER BY d ASC"""
        )]
        if len(all_days) < 2:
            return {
                "meta": {
                    "empty": True,
                    "requested_days": days,
                    "days_available": len(all_days),
                    "window_days": all_days,
                    "baseline_available": False,
                    "message": ("至少需要 2 个自然日的数据才能算累计变化"
                                if all_days else "库里还没有任何采集记录"),
                },
                "risers": [], "fallers": [],
            }

        window = all_days[-days:]
        start_day, end_day = window[0], window[-1]
        # 逐天聚合。窗口是天粒度、天数不多，按天查比一次性把全部快照拉回
        # Python 再分桶更好读，也直接复用了榜单同一套口径。
        per_day = {d: {it["game_name"]: it for it in daily.build_day_items(conn, d)}
                   for d in window}

        # 「最近一次异动」直接复用已落库的天级事件，口径与时间线完全一致；
        # 不在这里另算一套，否则同一款游戏会在两个页面上给出不同结论。
        span_from = all_days[max(0, len(all_days) - MOVER_EVENT_SPAN)]
        ev_map = {}
        for r in conn.execute(
                """SELECT game_name, COUNT(*) AS n,
                          MAX(COALESCE(day, substr(detected_at, 1, 10))) AS last_day,
                          SUM(CASE WHEN badge_type = 'cooling' THEN 1 ELSE 0 END)
                              AS cool_n,
                          GROUP_CONCAT(DISTINCT badge_type) AS kinds
                   FROM dark_horse_events
                   WHERE COALESCE(day, substr(detected_at, 1, 10)) >= ?
                   GROUP BY game_name""", (span_from,)):
            ev_map[r["game_name"]] = {
                "event_count": r["n"] or 0,
                "cooling_count": r["cool_n"] or 0,
                "last_event_day": r["last_day"],
                "kinds": sorted(set((r["kinds"] or "").split(",")) - {""}),
            }

    names = set()
    for d in window:
        names.update(per_day[d])

    last_idx = len(window) - 1
    risers, fallers = [], []

    for name in names:
        s_it = per_day[start_day].get(name)
        e_it = per_day[end_day].get(name)
        ref = e_it or s_it
        if not ref or not ref["is_qualified"]:
            continue
        # 体量门槛取两端较大值：窗口内从大到小消失也算「有事发生」，不该被
        # 末日的 0 房间挡掉。
        peak = max((s_it or {}).get("peak_rooms") or 0,
                   (e_it or {}).get("peak_rooms") or 0)
        if peak < daily.SURGE_MIN_ROOMS:
            continue

        # 窗口内每天的日主分；缺数据的日填 None（前端画断点，不连线）
        series = [round(per_day[d][name]["avg_score"], 4) if name in per_day[d]
                  else None for d in window]
        deltas = _day_deltas(series)

        # 起跳日：窗口内最猛的一次正跃升；同幅度取更近的一天（更可能是当前
        # 那波行情），前端据此写「D-2 起跳」。
        up_hits = [(i, dl) for i, dl in deltas if dl > 0]
        surge_i, surge_delta = (max(up_hits, key=lambda x: (x[1], x[0]))
                                if up_hits else (None, None))
        # 跌榜要的是「哪一天跌得最狠」，不是哪天涨过。同幅度取更近的一天，
        # 负号翻转后再取最小，等价于「最负 + 最近」。
        down_hits = [(i, dl) for i, dl in deltas if dl < 0]
        drop_i, drop_delta = (min(down_hits, key=lambda x: (x[1], -x[0]))
                              if down_hits else (None, None))

        # 从末日往回数同向连续天数：区分「连涨 4 天」和「昨天脉冲一下就没了」
        streak_dir, streak = 0, 0
        for _, dl in reversed(deltas):
            d_now = 1 if dl > 0 else (-1 if dl < 0 else 0)
            if d_now == 0:
                break
            if streak_dir == 0:
                streak_dir = d_now
            if d_now != streak_dir:
                break
            streak += 1

        item = {
            "game_name": name,
            "category": ref["category"],
            # 双端由名单派生（db.is_dual_end），不落库：改名单后本轮结果立刻生效。
            # 雷达页把它单独列成一列，和榜单页「类型」列同一口径。
            "dual_end": db.is_dual_end(name, ref["category"]),
            "sparkline": series,
            "start_score": series[0],
            "end_score": series[-1],
            "start_rank": (s_it["all_rank"] if s_it else None),
            "end_rank": (e_it["all_rank"] if e_it else None),
            "start_rooms": (s_it or {}).get("peak_rooms"),
            "end_rooms": (e_it or {}).get("peak_rooms"),
            # 日均房间数：判断「体量是不是真的长大了」比峰值可靠。峰值只要
            # 某天有一个大主播开播就会虚高（蓝色星原 11-27 峰值 265 间，但
            # 当天中位只有 4~9 间），拿峰值算增长会得出「没变」的结论。
            "start_avg_rooms": (s_it or {}).get("avg_rooms"),
            "end_avg_rooms": (e_it or {}).get("avg_rooms"),
            "platforms": {p: {"rooms": ref["platforms"][p]["rooms"]}
                          for p in db.PLATFORMS},
            "delta_pp": None,
            "growth_pct": None,
            "rooms_change": None,
            "rank_change": None,
            "is_new": False,
            "disappeared": False,
            "low_base": False,
            "volume_real": False,
            "intensity": None,
            # 爆发倍数与房间倍数在排序前统一算（见 risers.sort 上方）：
            # 它们只用于 burst 排序轴和散点图气泡大小，不参与三处强度赋值。
            "burst_ratio": None,
            "rooms_growth": None,
            "surge_day": window[surge_i] if surge_i is not None else None,
            "surge_delta_pp": surge_delta,
            "surge_days_ago": (last_idx - surge_i) if surge_i is not None else None,
            "drop_day": window[drop_i] if drop_i is not None else None,
            "drop_delta_pp": drop_delta,
            "drop_days_ago": (last_idx - drop_i) if drop_i is not None else None,
            "up_days": sum(1 for _, dl in deltas if dl > 0),
            "down_days": sum(1 for _, dl in deltas if dl < 0),
            "compare_days": len(deltas),
            "streak": streak,
            "streak_dir": streak_dir,
            "last_delta_pp": deltas[-1][1] if deltas else None,
            "still_rising": bool(deltas and deltas[-1][1] > 0),
            "rebounded": False,
            "events": ev_map.get(name),
        }

        if s_it and e_it:
            base = s_it["avg_score"]
            delta = e_it["avg_score"] - base
            item["delta_pp"] = round(delta, 4)
            item["growth_pct"] = round(delta / base * 100, 1) if base else None
            if item["start_rooms"] is not None and item["end_rooms"] is not None:
                item["rooms_change"] = item["end_rooms"] - item["start_rooms"]
            if s_it["all_rank"] is not None and e_it["all_rank"] is not None:
                item["rank_change"] = s_it["all_rank"] - e_it["all_rank"]
            # 起点分极低时百分比会放大成 4~5 位数（实测明日方舟 0.013 → 1.54
            # 显示 +12144%），这种「涨幅」只反映分母接近 0，不是热度真涨了
            # 一万倍。但仍要看体量：如果房间数与名次都真的动了，那就是真崛起。
            item["low_base"] = base < LOW_BASE_SCORE
            item["volume_real"] = _volume_real(item)
            item["intensity"] = _intensity(item)
            # 起跳后已经吐回去一半以上：净值说明不了它动过，但峰值跃升能。
            if surge_delta is not None and delta < surge_delta * 0.5:
                item["rebounded"] = True
            if delta >= min_delta:
                risers.append(item)
            elif delta <= -min_delta:
                fallers.append(item)
            elif surge_delta is not None and surge_delta >= min_delta:
                # 净变化不显著，但窗口内有过一次达标跃升 → 仍留在雷达上。
                # 这正是「起跳那天没空看」的那类：起跳日留痕，回落也看得见。
                risers.append(item)
        elif e_it:
            # 首日还没有它 → 窗口内新出现。没有起点就没有百分比，增量按
            # 「从 0 到当前分」看待，这正是最纯粹的「从无到有」。
            item["is_new"] = True
            item["delta_pp"] = round(item["end_score"] or 0, 4)
            item["intensity"] = _intensity(item)
            if ((item["end_rank"] is not None and item["end_rank"] <= 120)
                    or (item["end_score"] or 0) >= min_delta):
                risers.append(item)
        elif s_it:
            # 末日已经没有它 → 窗口内消失，是最极端的下跌。
            item["disappeared"] = True
            item["delta_pp"] = round(-(item["start_score"] or 0), 4)
            item["intensity"] = _intensity(item)
            fallers.append(item)

    # 排序：直接按「异动强度」降序，不再先分层。
    #
    # 旧实现用 tier 分层（新出现 > 仍在涨 > 涨后走平 > 回落）把「趋势状态」
    # 当成第一排序键，于是「蓝色星原：旅谣」——房间 4 → 261 间、名次 146 名
    # → 24 名、份额 ×22 ——因为起点分低被 tier+4 降到榜尾，而它明明是窗口内
    # 最剧烈的异动之一。用户看的是「谁动得最猛」，不是「谁最后一天还在涨」；
    # 趋势状态属于**状态标签**（单独一列），不该兼任排序。
    #
    # is_new / disappeared 是「从无到有」「从有到无」的极端情形，强度公式里
    # 它们的 delta 已经很大，不需要额外加权；但仍给 0.5 分的微弱优先，让
    # 同强度的「新面孔」排在老面孔前面。
    #
    # burst / share 轴不加这 0.5 分：那两条轴都是纯单维度比较，掺一个常量
    # 会让「并列第 3」变成「第 3 和第 4」，而分不出差别的原因读者看不到。
    for it in risers + fallers:
        it["burst_ratio"] = _burst_ratio(it)
        it["rooms_growth"] = _rooms_growth(it)

    def _key_intensity(r):
        inten = r["intensity"] or 0
        if r["is_new"] or r["disappeared"]:
            inten += 0.5
        return (-inten, r["game_name"])

    def _key_share(r):
        # 上涨按 delta 降序，下跌按 delta 升序（跌得最狠的在前）——同一个
        # 函数服务 risers 和 fallers 两边，所以用绝对值再按符号校正。
        v = r["delta_pp"] or 0
        return (-abs(v), r["game_name"])

    def _key_burst(r):
        # 倍数算不出来（起点不足 1 间、或无首末日名次）排最后，而不是当 0：
        # 「无法衡量」和「倍数=0」不是同一件事。
        b = r["burst_ratio"]
        return (b is None, -(b or 0), r["game_name"])

    key = {"intensity": _key_intensity, "share": _key_share, "burst": _key_burst}[sort]
    risers.sort(key=key)
    fallers.sort(key=key)

    sort_rules = {
        "burst": ("按「爆发倍数」降序（默认）—— 房间日均倍数与名次倍数取较大者，"
                  "回答谁相对自己的起点长得最猛；大基数上涨在这里会排到后面"),
        "intensity": ("按「异动强度」降序（份额变化 55% + 名次跃升 35% + "
                      "体量增长 10%），不按涨幅百分比"),
        "share": ("按份额净变化（百分点）绝对值降序 —— 谁对全网热度的绝对"
                  "贡献动得最多；小基数爆发在这里会排到后面"),
    }
    # 三条轴各自的短标签。前端切轴时在本地重排、不发请求，所以 label 也得
    # 随包下发：只让 rules.sort 走一趟网络，两份文案就会慢慢漂开。
    sort_labels = {"burst": "爆发倍数", "intensity": "异动强度", "share": "份额增量"}

    latest_event_day = max((v["last_event_day"] or "" for v in ev_map.values()),
                           default="") or None
    return {
        "meta": {
            "empty": False,
            "requested_days": days,
            "days_available": len(all_days),
            "window_days": window,
            "start_day": start_day,
            "end_day": end_day,
            "window_span": len(window),
            "degraded": len(window) < days,
            "min_delta": min_delta,
            "risers_total": len(risers),
            "fallers_total": len(fallers),
            # 是否被 limit 截断。三个排序轴只改变顺序、不改变成员，所以前端
            # 切轴时可以零请求地在本地重排 —— 但那条推论只在「返回的是全量」
            # 时成立。一旦截断，子集排序 ≠ 全量排序取前 N，前端必须重新请求，
            # 否则会排出与后端不一致的名次。这里显式告诉它到底截没截。
            "risers_truncated": len(risers) > limit,
            "fallers_truncated": len(fallers) > limit,
            "event_span_from": span_from,
            "latest_event_day": latest_event_day,
            "sort": sort,
            "sort_label": sort_labels[sort],
            # 三条轴的 label 与长文案全量下发：前端切轴走本地重排、不发请求，
            # footer 与图标题都要立刻换成新轴的说明。只把「当前轴」那一份发下来
            # 的话，本地重排后会显示上一轴的解释 —— 那是比闪屏更糟的错误信息。
            "sort_labels": sort_labels,
            "sort_rules": sort_rules,
            "rules": {
                "window": ("整段窗口：首日 vs 最后一个有数据的自然日，不是逐日环比；"
                           "中间每一天都参与「起跳日」与「持续性」计算"),
                "threshold": (f"净变化或窗口内单日跃升 ≥{min_delta:.2f} 个百分点才进榜；"
                              "首日缺席记「新出现」，末日缺席记「已消失」"),
                "min_rooms": (f"窗口内峰值房间 ≥{daily.SURGE_MIN_ROOMS}，"
                              "过滤小基数翻倍造成的假异动"),
                "low_base": (f"起点分 <{LOW_BASE_SCORE} 时涨幅百分比只反映小分母、"
                             "不参与排序；是否算「真崛起」由房间体量与名次跃升判断"),
                "sort": sort_rules[sort],
                "burst": ("爆发倍数 = 日均房间倍数与名次倍数取较大者，无单位；"
                          "起点不足 1 间或无首末日名次时算不出来，排最后"),
            },
        },
        "risers": risers[:limit],
        "fallers": fallers[:limit],
    }


# ---------------------------------------------------------------- /api/trends

# 长期追踪的时间跨度。异动雷达回答「最近谁动了」（窗口 3~14 天），
# 这里回答的是另一件事：「这几周/几个月，谁的市场份额在真的一直往上走」。
# 两件事的数据密度和噪声结构完全不同，所以不做成一个页面里的两个窗口选项 ——
# 把 1 年窗口塞进雷达页，近期的信号会被一年前的老数据淹没。
TREND_SPANS = {"1m": 30, "3m": 90, "6m": 180, "1y": 365}
TREND_SPAN_LABEL = {"1m": "近 1 个月", "3m": "近 3 个月", "6m": "近半年", "1y": "近 1 年"}


def auto_bucket_kind(span_days):
    """请求的跨度天数 → 默认粒度。目标是曲线上有 8~26 个点：太密看不出趋势，太稀丢形状。

    按**请求的跨度**决定，不按「库里实际有几天」：用户点「近 1 年」时预期横轴是月，
    若因为库里只有 77 天就切成周，横轴会变成 13 个周点 —— 看着像一年，其实只有
    三个月，比粒度粗一点更容易误导。历史不足由 meta.history_short 明确标出来。
    """
    if span_days <= 45:
        return "day"
    if span_days <= 210:
        return "week"
    return "month"


def _missing_days(days, end_day, span_days, first_day_available):
    """窗口内「本该有数据、却整天没采到」的天数。

    不能直接用 `span_days - len(days)`：新库只有 77 天历史时请求 1 年，会算出
    「缺 288 天采集」—— 那 288 天在库里根本还不存在，是历史不足而不是断采。
    所以先把窗口裁到「库里历史真正覆盖」的那一段，只数这段里的洞。
    """
    anchor = daily.parse_day(end_day)
    start = daily.parse_day(days[0]) if days else None
    have_from = daily.parse_day(first_day_available)
    if not anchor or not start:
        return 0
    if have_from and have_from > start:
        start = have_from
    covered = (anchor - start).days + 1
    return max(0, covered - len(days))


@app.get("/api/trends")
def api_trends(
    span: str = Query("3m"),
    bucket: str = Query("auto"),
    category: str = Query("default"),
    limit: int = Query(24, ge=3, le=80),
    sort: str = Query("gain"),
):
    """长跨度趋势：按日/周/月分桶，给每款游戏一条「占有率」序列。

    口径复用榜单那一条链（日聚合取中位数 → 跨天再取中位数），不另算一套，
    否则同一个分数在趋势页和榜单页会不一样。分桶只是**换横轴刻度**，
    不改变任何聚合规则。
    """
    if span not in TREND_SPANS:
        raise HTTPException(400, f"span 必须是 {list(TREND_SPANS)} 之一")
    if bucket != "auto" and bucket not in daily.BUCKET_KINDS:
        raise HTTPException(400, f"bucket 必须是 auto 或 {list(daily.BUCKET_KINDS)} 之一")
    if category not in CATEGORIES:
        raise HTTPException(400, f"category 必须是 {CATEGORIES} 之一")
    if sort not in ("gain", "score", "drop"):
        raise HTTPException(400, "sort 必须是 gain / score / drop 之一")

    with db.connect() as conn:
        snaps = conn.execute(
            "SELECT id, collected_at FROM snapshots ORDER BY collected_at ASC, id ASC"
        ).fetchall()
        if not snaps:
            return {"meta": {"empty": True}, "buckets": [], "series": []}

        by_day = snapshots_by_day(snaps)
        all_days = [d for d, _ in by_day]
        end_day = all_days[-1]
        span_days = TREND_SPANS[span]
        anchor = daily.parse_day(end_day) or datetime.now().date()
        cutoff = (anchor - timedelta(days=span_days - 1)).isoformat()
        days = [d for d in all_days if d >= cutoff]
        if not days:
            return {"meta": {"empty": True, "message": "该跨度内没有采集记录"},
                    "buckets": [], "series": []}

        kind = auto_bucket_kind(span_days) if bucket == "auto" else bucket
        groups = daily.group_days_by_bucket(days, kind)
        day_snaps = dict(by_day)

        # 逐桶聚合。桶内天数有限（日=1、周≤7、月≤31），按桶查库比把整年
        # game_metrics 一次性拉回 Python 省内存得多。
        buckets, per_bucket = [], []
        for key, ds in groups:
            subset = [s for d in ds for s in day_snaps[d]]
            items, _used_days = load_daily_items(conn, subset)
            per_bucket.append({it["game_name"]: it for it in items})
            start_s, end_s = daily.bucket_bounds(key, kind)
            # 桶还没走完（止日超过最后有数据的那天）→ 这个点只代表部分天数，
            # 必须标出来，否则「本月只过了 3 天」会被当成整月下跌。
            complete = end_s <= end_day
            buckets.append({
                "key": key,
                "label": daily.bucket_label(key, kind),
                "start": start_s,
                "end": end_s,
                "days": len(ds),
                "day_list": ds,
                "complete": complete,
                "games": len(per_bucket[-1]),
            })

        # 每桶的全品类名次（含手游）：趋势页也要能说「它在市场里的位置」，
        # 用主榜口径会把所有手游的名次留空。
        bucket_ranks = []
        for items in per_bucket:
            pool = [it for it in items.values() if it["is_qualified"]]
            pool.sort(key=lambda it: (-it["avg_score"], it["game_name"]))
            bucket_ranks.append(
                {it["game_name"]: i for i, it in enumerate(pool, 1)})

        # 收集窗口内出现过、且符合当前品类筛选的游戏
        names, meta_of = [], {}
        for items in per_bucket:
            for name, it in items.items():
                if not match_category(it, category):
                    continue
                if name not in meta_of:
                    names.append(name)
                    meta_of[name] = it
        if not names:
            return {"meta": {"empty": False, "no_data": True, "days": len(days),
                             "bucket": kind,
                             "message": "该品类在本跨度内没有达标游戏"},
                    "buckets": buckets, "series": []}

        series = []
        for name in names:
            points = [bi.get(name, {}).get("avg_score") for bi in per_bucket]
            # 缺桶记 None 而不是 0：某周没开播和「热度归零」是两件事
            first_i = next((i for i, v in enumerate(points) if v is not None), None)
            last_i = next((i for i in range(len(points) - 1, -1, -1)
                           if points[i] is not None), None)
            start_score = points[first_i] if first_i is not None else None
            end_score = points[last_i] if last_i is not None else None
            delta = (round(end_score - start_score, 4)
                     if start_score is not None and end_score is not None else None)
            r0 = bucket_ranks[first_i].get(name) if first_i is not None else None
            r1 = bucket_ranks[last_i].get(name) if last_i is not None else None
            it = meta_of[name]
            series.append({
                "game_name": name,
                "category": it["category"],
                "dual_end": db.is_dual_end(name, it["category"]),
                "points": [round(v, 4) if v is not None else None for v in points],
                # 出现的桶数 / 窗口桶数：一眼看出是「一直在榜」还是「偶尔冒头」
                "present": sum(1 for v in points if v is not None),
                "start_score": start_score,
                "end_score": end_score,
                "delta_pp": delta,
                "start_rank": r0,
                "end_rank": r1,
                "rank_change": (r0 - r1) if (r0 and r1) else None,
                "peak_rooms": it["peak_rooms"],
            })

        if sort == "score":
            series.sort(key=lambda r: (-(r["end_score"] or 0), r["game_name"]))
        elif sort == "drop":
            series.sort(key=lambda r: ((r["delta_pp"] if r["delta_pp"] is not None
                                        else 0), r["game_name"]))
        else:
            series.sort(key=lambda r: (-(r["delta_pp"] if r["delta_pp"] is not None
                                         else -999), r["game_name"]))
        total_games = len(series)
        series = series[:limit]

        return {
            "meta": {
                "empty": False,
                "span": span,
                "span_label": TREND_SPAN_LABEL[span],
                "span_days": span_days,
                "bucket": kind,
                "bucket_label": daily.BUCKET_LABEL[kind],
                "start_day": days[0],
                "end_day": end_day,
                "days_in_window": len(days),
                "days_available": len(all_days),
                # 两件不同的事，不能合成一个 degraded：
                #   history_short —— 库里最早的记录比请求跨度还新，曲线起点被截断；
                #   days_missing  —— 跨度内中间有整天没采到（断采），曲线上会断开。
                # 前者要说「数据不够久」，后者要说「中间断过」，否则用户分不清是
                # 「这款游戏那周没开播」还是「我们那周没采」。
                "history_short": (anchor - (daily.parse_day(days[0]) or anchor)).days + 1
                                 < span_days,
                # 只算「窗口内、库里已有历史覆盖、却没采到」的天数：
                # 把历史不足的天也计进来，会报出「缺 288 天采集」这种假警报 ——
                # 那 288 天在库里根本还不存在，不是断采。
                "days_missing": _missing_days(days, end_day, span_days, all_days[0]),
                "buckets_total": len(buckets),
                "games_total": total_games,
                "shown": len(series),
                "sort": sort,
                "rules": {
                    "bucket": ("横轴按自然日/周/月分桶；周以周一为始（ISO 8601）。"
                               "分桶只换横轴刻度，不改聚合规则"),
                    "score": ("每个点是该桶内所有采集轮次的中位数的中位数 —— "
                              "与榜单页同一口径，所以同一款游戏在这两页不会打架"),
                    "gap": ("某桶完全没有开播记录时该点是断点，不补 0："
                            "「没开播」不是「热度归零」"),
                    "complete": ("桶的止日超过最后有数据的那天时标为「未走完」，"
                                 "那个点只代表部分天数"),
                },
            },
            "buckets": buckets,
            "series": series,
        }


# ---------------------------------------------------------------- /api/game

@app.get("/api/game/{game_name:path}")
def api_game(game_name: str):
    with db.connect() as conn:
        snaps = conn.execute(
            "SELECT * FROM snapshots ORDER BY collected_at ASC, id ASC"
        ).fetchall()
        if not snaps:
            raise HTTPException(404, "数据库还没有任何采集记录")

        latest = snaps[-1]
        # 本轮未出现的游戏没有快照行（房间已下播），回退到它最近一次出现的快照，
        # 否则榜单/时间线里的历史游戏链接会直接 404。
        latest_row = conn.execute(
            """SELECT g.*, s.collected_at AS snapshot_collected_at
               FROM game_metrics g JOIN snapshots s ON s.id = g.snapshot_id
               WHERE g.game_name=?
               ORDER BY s.collected_at DESC, s.id DESC LIMIT 1""",
            (game_name,),
        ).fetchone()
        if latest_row is None:
            raise HTTPException(404, f"未找到「{game_name}」的任何采集数据")
        row_snapshot_id = latest_row["snapshot_id"]

        # 历史时序：全部快照里该游戏的三平台房间/人气
        hist = conn.execute(
            """SELECT s.collected_at, s.id AS snapshot_id,
                      g.composite_score, g.heat_share, g.rank,
                      g.total_rooms, g.total_heat,
                      g.douyu_rooms, g.douyu_heat,
                      g.huya_rooms,  g.huya_heat,
                      g.bili_rooms,  g.bili_heat,
                      g.top3_ratio, g.category, g.is_qualified
               FROM game_metrics g JOIN snapshots s ON s.id = g.snapshot_id
               WHERE g.game_name=?
               ORDER BY s.collected_at ASC, s.id ASC""",
            (game_name,),
        ).fetchall()

        series = [{
            "collected_at": h["collected_at"],
            "score": round(h["composite_score"], 4),
            # 均衡人气指数：跨平台可比（绝对人气受三家人气货币量级差污染）
            "heat_share": round(h["heat_share"] or 0, 4),
            "rank": h["rank"],
            "total_rooms": h["total_rooms"],
            "total_heat": h["total_heat"],
            "top3_ratio": round(h["top3_ratio"] or 0, 4),
            "platforms": {
                p: {"rooms": h[f"{p}_rooms"], "heat": h[f"{p}_heat"]}
                for p in db.PLATFORMS
            },
        } for h in hist]

        streamers = conn.execute(
            """SELECT platform, position, streamer_name, room_title, room_heat, room_url
               FROM top_streamers
               WHERE snapshot_id=? AND game_name=?
               ORDER BY platform, position""",
            (row_snapshot_id, game_name),
        ).fetchall()
        streamer_map = {p: [] for p in db.PLATFORMS}
        for s in streamers:
            streamer_map.setdefault(s["platform"], []).append({
                "position": s["position"],
                "streamer_name": s["streamer_name"],
                "room_title": s["room_title"],
                "room_heat": s["room_heat"],
                "room_url": s["room_url"],
            })

        badges = conn.execute(
            """SELECT * FROM dark_horse_events
               WHERE game_name=? ORDER BY detected_at DESC, id DESC LIMIT 6""",
            (game_name,),
        ).fetchall()

        prev = hist[-2] if len(hist) >= 2 else None

        # ---- 日级定位：环比与升降也必须以「天」为单位 ----
        # 逐轮的 rank_delta / score_growth_pct 只反映几分钟内的抖动（推荐位轮换、
        # 主播上下播），拿它当「热度环比」展示会让人误读成当天趋势。
        day_keys = [r["d"] for r in conn.execute(
            """SELECT DISTINCT substr(s.collected_at, 1, 10) AS d
               FROM game_metrics g JOIN snapshots s ON s.id = g.snapshot_id
               WHERE g.game_name=?
               ORDER BY d DESC LIMIT 4""",
            (game_name,),
        )]
        cur_day = day_keys[0] if day_keys else None
        base_day = day_keys[1] if len(day_keys) > 1 else None
        # 只聚合「当天」与「基线日」，且用紧凑口径：详情页只要这一只游戏的日指标
        # 与名次，没必要把整榜（实测 3108~4472 行 / 630~780 只游戏）聚合成完整条目
        # —— 用 build_day_items 时三天合计 564ms，占本接口总耗时 98% 以上。
        # day_keys[2:] 只用于 days_accumulated 计数，不参与聚合。
        briefs = daily.build_day_briefs(conn, [d for d in (cur_day, base_day) if d])
        cur_it = briefs.get(cur_day, {}).get(game_name) if cur_day else None
        base_it = briefs.get(base_day, {}).get(game_name) if base_day else None
        day_growth = None
        if cur_it and base_it and base_it["avg_score"]:
            day_growth = round(
                (cur_it["avg_score"] - base_it["avg_score"]) / base_it["avg_score"] * 100, 1)
        day_rank_delta = None
        if cur_it and base_it and cur_it.get("rank") and base_it.get("rank"):
            day_rank_delta = base_it["rank"] - cur_it["rank"]

        metrics = {
            "game_name": game_name,
            "category": latest_row["category"],
            "is_qualified": bool(latest_row["is_qualified"]),
            "composite_score": round(latest_row["composite_score"], 4),
            # 均衡人气指数：与复合分同源（都基于平台内份额），但只含人气、不含房间数，
            # 权重为 1:1。两者并列展示才能看出「这个游戏是靠人气强，还是靠开播房间多」。
            "heat_share": round(latest_row["heat_share"] or 0, 4),
            "rank": latest_row["rank"],
            "rank_delta": latest_row["rank_delta"],
            "score_growth_pct": latest_row["score_growth_pct"],
            "total_rooms": latest_row["total_rooms"],
            "total_heat": latest_row["total_heat"],
            "top3_ratio": round(latest_row["top3_ratio"] or 0, 4),
            "platform_count": latest_row["platform_count"],
            "platforms": {
                p: {
                    "label": db.PLATFORM_LABEL[p],
                    "rooms": latest_row[f"{p}_rooms"],
                    "heat": latest_row[f"{p}_heat"],
                    "rank": latest_row[f"{p}_rank"],
                }
                for p in db.PLATFORMS
            },
            "first_seen": hist[0]["collected_at"] if hist else None,
            "samples": len(hist),
            # 天级口径（前端用这几个字段展示「日环比 / 名次变化」）
            "day": cur_day,
            "days_accumulated": len(day_keys),
            "day_score": round(cur_it["avg_score"], 4) if cur_it else None,
            "day_peak_rooms": cur_it["peak_rooms"] if cur_it else None,
            "day_rounds": cur_it["samples"] if cur_it else 0,
            "day_rank": cur_it.get("rank") if cur_it else None,
            "baseline_day": base_day,
            "day_growth_pct": day_growth,
            "day_rank_delta": day_rank_delta,
            "prev_score": round(prev["composite_score"], 4) if prev else None,
        }
        return {
            "meta": {
                "collected_at": latest_row["snapshot_collected_at"],
                "latest_collected_at": latest["collected_at"],
                "snapshot_count": len(snaps),
                "stale": row_snapshot_id != latest["id"],
            },
            "metrics": metrics,
            "series": series,
            "streamers": streamer_map,
            "badges": [{
                "badge_type": b["badge_type"],
                "badge_label": BADGE_LABEL.get(b["badge_type"], b["badge_type"]),
                "detected_at": b["detected_at"],
                "growth_rate": b["growth_rate"],
                "rank_change": b["rank_change"],
                "reason": b["reason_text"],
            } for b in badges],
        }


# ---------------------------------------------------------------- AI 归因

# 归因是**按需**调用：只有用户点「联网检索」才走下面这条 POST。定时采集、
# 榜单刷新、雷达页自动轮询一律不碰它 —— 那是真金白银的 Token。
@app.get("/api/ai/config")
def api_ai_config_get():
    """配置明文永不出后端：api_key 只回显 `sk-****1234` 掩码。"""
    return ai_analyst.public_config()


@app.post("/api/ai/config")
def api_ai_config_post(payload: dict):
    """保存配置。前端把带掩码的 Key 原样提交回来时保留库里的真 Key。"""
    try:
        return ai_analyst.save_config(payload)
    except ai_analyst.AIConfigError as exc:
        raise HTTPException(400, str(exc))


@app.get("/api/ai/explain/{game_name:path}")
def api_ai_explain_get(game_name: str):
    """静默探缓存：详情页进页面只想知道「今天有没有现成的」，不该触发任何调用。"""
    today = db.now_iso()[:10]
    with db.connect() as conn:
        report = db.get_ai_explanation(conn, game_name, today)
    return {"game_name": game_name, "day": today,
            "cached": report is not None, "report": report}


@app.post("/api/ai/explain/{game_name:path}")
def api_ai_explain_post(game_name: str, payload: dict = None):
    """执行按需联网归因。`{"force": true}` 无视当日缓存重新检索。

    这是唯一会花钱的接口，所以异常要分清楚：配置缺失是**用户可修的**（400，
    文案指向设置页），上游失败是**用户管不了的**（502，把上游原话带出来）。
    """
    force = bool((payload or {}).get("force"))
    try:
        with db.connect() as conn:
            report = ai_analyst.analyze_game(conn, game_name, force=force)
    except ai_analyst.AIConfigError as exc:
        raise HTTPException(400, str(exc))
    except ai_analyst.AIRequestError as exc:
        raise HTTPException(502, str(exc))
    return report


@app.get("/api/ai/explained")
def api_ai_explained(day: str = Query(None), days: int = Query(7, ge=1, le=60)):
    """近 N 日已有归因报告的游戏名集合 —— 雷达页据此点亮「已分析」标记。

    为什么不逐行调 /api/ai/explain：雷达页一次要标几十行，那会打出几十个
    请求，且每个都要开一次库连接。
    """
    day = day or db.now_iso()[:10]
    with db.connect() as conn:
        games = db.list_ai_explained_games(conn, day, days=days)
    return {"day": day, "days": days, "games": sorted(games)}


@app.get("/api/ai/usage")
def api_ai_usage():
    """累计用量：总花费 / 今日花费 / 按模型分。

    数据来自 ai_usage 流水（每次调用一行），不是对 ai_explanations 求和 ——
    重新检索会覆盖报告行，从那里求和会把历史花销算丢。
    """
    with db.connect() as conn:
        summary = db.ai_usage_summary(conn)
    summary["pricing"] = {
        "currency": "CNY",
        "note": "按官方价目表估算（元/百万 token），以 DeepSeek 账单为准",
        "table": ai_analyst.PRICING,
    }
    return summary


@app.post("/api/ai/prompt/preview")
def api_ai_prompt_preview(payload: dict = None):
    """预览「真正发给模型的完整提示词」。

    提示词分三块：system（可改）、程序拼装的数据段（不可改，是实时算出来的
    事实）、输出结构（可改）。只放出可改的两块而不给看拼装结果，「提示词能
    看到」就是半句空话 —— 所以这里用示例数据拼一遍全文回给前端。

    接受 draft 里的 system_prompt / structure_hint：用户改完还没保存也能预览，
    否则每次改一个字都要先存一遍才知道效果。
    """
    return {"messages": ai_analyst.preview_messages(payload or {})}


# ---------------------------------------------------------------- 手动采集

_collect_lock = threading.Lock()
_collect_state = {
    "running": False,
    "started_at": None,
    "finished_at": None,
    "ok": None,
    "error": None,
    "snapshot_id": None,
    "events": 0,
    "trigger": "manual",     # manual / schedule:YYYY-MM-DD HH:MM
}


def _collect_worker():
    global _collect_state
    try:
        import collector
        snap = collector.run_collection()
        with db.connect() as conn:
            latest = db.latest_snapshot(conn)
        _collect_state.update({
            "ok": True, "error": None,
            "snapshot_id": latest["id"] if latest else None,
            "collected_at": snap["meta"]["collected_at"],
        })
    except Exception as exc:                       # noqa: BLE001
        traceback.print_exc()
        _collect_state.update({"ok": False, "error": f"{type(exc).__name__}: {exc}"})
    finally:
        _collect_state["running"] = False
        _collect_state["finished_at"] = datetime.now().isoformat(timespec="seconds")
        try:
            _collect_lock.release()
        except RuntimeError:
            pass


def start_collection(trigger="manual"):
    """尝试启动一轮采集。返回 False 表示已有一轮在跑（调用方据此跳过）。

    手动按钮与定时调度共用这一处，避免两条路径各自维护一套防重入逻辑 ——
    否则「定时到点时用户也点了手动」会并发打两轮，白白加倍请求量。
    """
    if not _collect_lock.acquire(blocking=False):
        return False
    _collect_state.update({
        "running": True,
        "started_at": datetime.now().isoformat(timespec="seconds"),
        "finished_at": None, "ok": None, "error": None,
        "trigger": trigger,
    })
    threading.Thread(target=_collect_worker, name="collect-worker", daemon=True).start()
    return True


@app.post("/api/collect/trigger")
def api_collect_trigger():
    if not start_collection("manual"):
        return JSONResponse(
            {"accepted": False, "reason": "已有一轮采集正在进行，请等待完成",
             "started_at": _collect_state["started_at"]},
            status_code=409,
        )
    return {"accepted": True, "started_at": _collect_state["started_at"],
            "note": "约 90 秒完成，期间维持串行低频请求"}


@app.get("/api/collect/status")
def api_collect_status():
    return dict(_collect_state)


# ---------------------------------------------------------------- 采集设置

@app.get("/api/schedule")
def api_schedule_get():
    data = scheduler.status()
    data["collect"] = dict(_collect_state)
    return data


@app.post("/api/schedule")
def api_schedule_post(payload: dict):
    """保存采集设置。只接受白名单字段，非法项忽略并回报，不静默吞掉。"""
    cfg, ignored = scheduler.update(payload)
    out = scheduler.status()
    out["ignored"] = ignored
    if ignored:
        out["note"] = f"以下字段无效已忽略：{', '.join(ignored)}"
    return out


@app.post("/api/schedule/test")
def api_schedule_test(payload: dict):
    """只算「按这份设置下次何时跑」，不落库 —— 前端改时刻时即时预览。"""
    merged = dict(scheduler.load())
    if "mode" in payload and payload["mode"] in ("daily", "interval"):
        merged["mode"] = payload["mode"]
    if "times" in payload:
        times = scheduler._parse_times(payload.get("times"))
        if times:
            merged["times"] = times
    if "interval_hours" in payload:
        try:
            merged["interval_hours"] = float(payload["interval_hours"])
        except (TypeError, ValueError):
            pass
    merged["enabled"] = True          # 预览一律按「假如启用」来算
    nxt = scheduler.next_run(merged)
    return {"next_run": nxt.isoformat(timespec="seconds") if nxt else None,
            "next_run_display": nxt.strftime("%m-%d %H:%M") if nxt else None}


# 调度线程在进程启动时拉起；enabled=False 时它只是空转，不会发任何请求。
_scheduler = scheduler.Scheduler(fire=start_collection)


@app.on_event("startup")
def _start_scheduler():
    db.init_db()
    _scheduler.start()
    cfg = scheduler.load()
    print(f"[调度] 采集{'已启用' if cfg['enabled'] else '未启用'} · "
          f"模式 {cfg['mode']} · 时刻 {','.join(cfg['times'])}", flush=True)


# ---------------------------------------------------------------- 静态托管

if os.path.isdir(STATIC_DIR):
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/")
def index():
    page = os.path.join(STATIC_DIR, "index.html")
    if not os.path.exists(page):
        raise HTTPException(503, "static/index.html 不存在")
    # 首页是每次改版都要立刻生效的那一个：没有 Cache-Control 的 HTML 会被
    # 浏览器按 last-modified 做启发式缓存，改完后可能几小时内还看旧页面。
    # no-cache 要求每次回源校验；本机 starlette 0.41.3 的 FileResponse 不处理
    # If-None-Match，所以实际是每次 200 全量返回（82KB，可忽略）——宁可多传
    # 一次，也不要让人看到旧版。
    return FileResponse(page, media_type="text/html; charset=utf-8",
                        headers={"Cache-Control": "no-cache"})


if __name__ == "__main__":
    import uvicorn

    host = "127.0.0.1"
    port = 8765
    argv = sys.argv[1:]
    for i, a in enumerate(argv):
        if a == "--port" and i + 1 < len(argv):
            port = int(argv[i + 1])
        elif a == "--host" and i + 1 < len(argv):
            host = argv[i + 1]
    db.init_db()
    print(f"游戏热度雷达 · FastAPI → http://{host}:{port}", flush=True)
    uvicorn.run(app, host=host, port=port, log_level="info")