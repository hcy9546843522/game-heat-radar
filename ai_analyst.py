# -*- coding: utf-8 -*-
"""
game-heat-radar / ai_analyst.py
===============================
「这只游戏这两天为什么突然起飞」—— 用 DeepSeek 联网检索 + 本地时序证据做归因。

三条硬约束写在这里，因为它们是这个模块存在的理由：

  1. **只在用户手动点击时调用**。定时采集（collector / scheduler）永不 import
     本模块 —— 那是有 Token 成本的调用，绝不能挂在无人值守的路径上。
  2. **按自然日落库缓存**。同一款游戏同一天只调一次模型，之后读库。归因结论
     本来就该与当天数据对应，反复重算只会烧钱且给出互相矛盾的版本。
  3. **本地证据先于模型输出**。喂给模型的是我们自己算出来的轨迹（近 7 日名次、
     日均房间倍数）和第一手直播间标题；模型负责「联系外部世界找原因」，
     不负责替我们编数字。

为什么不 import server.py：server 会 import 本模块（提供 /api/ai/*），反向
import 立刻循环依赖。所以这里需要的历史口径一律走 daily.build_day_briefs
（与 /api/game 用的是同一份实现，口径不会打架）。
"""

import json
import os
import re
import threading
from datetime import datetime

import requests

import daily
import db

try:                      # 容器内 TZ=Asia/Shanghai，但显式指定更保险：
    from zoneinfo import ZoneInfo   # 宿主机时区配错时不会把「高峰/空闲」判反
    _BJ = ZoneInfo("Asia/Shanghai")
except Exception:         # 极简镜像可能没有 tzdata
    _BJ = None

# ---------------------------------------------------------------- 配置

AI_CONFIG_PATH = os.path.join(db.DATA_DIR, "ai_config.json")

DEFAULTS = {
    "base_url": "https://api.deepseek.com",
    "api_key": "",
    "model": "deepseek-flash",
    # DeepSeek 原生联网搜索：请求体里声明 tools=[{"type": "deepseek_web_search"}]。
    # 关掉它归因就只能靠模型自身知识 —— 那对「这两天发生了什么」基本无用。
    "enable_web_search": True,
    # 提示词可由用户改。空字符串 = 用下面内置的那一份；非空则整段替换。
    # 只开放「角色与写作要求」和「输出结构」两段 —— 中间的数据部分是程序
    # 用 query 结果拼出来的，让用户改那段只会得到对不上号的分析。
    "system_prompt": "",
    "structure_hint": "",
}

# 提示词长度上限。放开手让人贴，一不留神把几万字塞进 system，每次调用
# 都按输入 token 计费，等于让用户在设置页里给自己挖坑。
PROMPT_MAX_CHARS = 6000

# 官方价目（元 / 百万 token）。来源：api-docs.deepseek.com/zh-cn/quick_start/pricing
# 单价会随官方调价变化，所以这里连同「当时按哪个档算的」一起落库（price_tier），
# 事后复核账单时才对得上。
PRICING = {
    "deepseek-flash": {
        "idle": {"in_miss": 1.0, "in_hit": 0.02, "out": 4.0},
        "peak": {"in_miss": 2.0, "in_hit": 0.04, "out": 8.0},
    },
    "deepseek-v4-pro": {
        "idle": {"in_miss": 4.5, "in_hit": 0.15, "out": 13.5},
        "peak": {"in_miss": 9.0, "in_hit": 0.30, "out": 27.0},
    },
}

# 旧模型名/别名 → 价目表里的正式名。官方说旧名仍可调用但按 Flash 计费。
_MODEL_ALIAS = {
    "deepseek-v4-flash": "deepseek-flash",
    "deepseek-v4-flash-vision-exp": "deepseek-flash",
    "deepseek-chat": "deepseek-flash",
    "deepseek-reasoner": "deepseek-flash",
}

# 请求超时。故意偏紧：联网检索一次 + 生成三段正文，正常 15~30s；
# 卡到 45s 还不回来说明对方在跑多轮深度搜索，继续等只会让用户盯着转圈。
REQUEST_TIMEOUT = 45

_lock = threading.Lock()

# 关键点：deepseek-flash 默认开启 thinking，此时 deepseek_web_search 会升级成
# 「深度搜索」（多轮检索 + 打开页面 + 边想边搜），实测必然超过 45s 超时。显式
# 关掉 thinking 才是官网说的「一次搜索 + 带引用作答」，与这个超时匹配。
_THINKING_OFF = {"type": "disabled"}


class AIConfigError(Exception):
    """配置缺失/不合法（典型：没填 API Key）。上层应回 400 并给可操作的提示。"""


class AIRequestError(Exception):
    """调用上游失败（网络 / 上游 4xx5xx / 响应结构异常）。上层应回 502。

    `usage` 带上失败那一刻已知的用量：请求被审核拦下或返回空内容时，token
    其实已经烧掉了，账单要能对上 —— 所以异常也要能把用量带出去记账。
    """

    def __init__(self, message, usage=None):
        super().__init__(message)
        self.usage = usage


def _mask_key(key):
    """`sk-abcdefgh1234` → `sk-****1234`。

    只回显尾部 4 位：够用户确认「填的是哪把 Key」，又不至于把整串 Key 送到
    浏览器里 —— 这个页面可能被投到内网任意一台机器上打开。
    """
    key = (key or "").strip()
    if not key:
        return ""
    if len(key) <= 8:
        return "*" * len(key)
    head = key[:3] if key.startswith("sk-") else ""
    return f"{head}****{key[-4:]}"


def load_config():
    """读配置；文件缺失或损坏一律回落默认值（配置坏了不该让页面打不开）。"""
    cfg = dict(DEFAULTS)
    if not os.path.exists(AI_CONFIG_PATH):
        return cfg
    try:
        with open(AI_CONFIG_PATH, encoding="utf-8") as fh:
            saved = json.load(fh)
    except (OSError, ValueError):
        return cfg
    if not isinstance(saved, dict):
        return cfg
    for key in ("base_url", "model"):
        val = saved.get(key)
        if isinstance(val, str) and val.strip():
            cfg[key] = val.strip()
    if isinstance(saved.get("api_key"), str):
        cfg["api_key"] = saved["api_key"].strip()
    if isinstance(saved.get("enable_web_search"), bool):
        cfg["enable_web_search"] = saved["enable_web_search"]
    for key in ("system_prompt", "structure_hint"):
        val = saved.get(key)
        if isinstance(val, str):
            cfg[key] = val
    return cfg


def public_config():
    """给前端的配置：Key 只回显掩码，绝不回传明文。

    提示词同时给「当前生效值」和「内置默认值」：设置页要能一键恢复默认，
    也得让用户看清自己到底改掉了哪一段（空字符串代表用的是默认）。
    """
    cfg = load_config()
    return {
        "base_url": cfg["base_url"],
        "api_key": _mask_key(cfg["api_key"]),
        "has_key": bool(cfg["api_key"]),
        "model": cfg["model"],
        "enable_web_search": cfg["enable_web_search"],
        "system_prompt": cfg["system_prompt"],
        "structure_hint": cfg["structure_hint"],
        "default_system_prompt": SYSTEM_PROMPT,
        "default_structure_hint": STRUCTURE_HINT,
        "prompt_max_chars": PROMPT_MAX_CHARS,
    }


def save_config(patch):
    """合并保存。前端把带掩码的 Key 原样提交回来时，保留库里的真 Key。

    为什么必须特判：用户改了模型名点保存，输入框里显示的是 `sk-****1234`。
    若照单全收，真 Key 就被这串星号覆盖了，下次分析直接 401 —— 而且用户
    完全看不出自己做了什么。
    """
    if not isinstance(patch, dict):
        raise AIConfigError("配置格式不对")
    with _lock:
        cfg = load_config()
        for key in ("base_url", "model"):
            if key in patch:
                val = str(patch.get(key) or "").strip()
                if val:
                    cfg[key] = val
        if "api_key" in patch:
            incoming = str(patch.get("api_key") or "").strip()
            # 空字符串 = 用户想清空；含 `*` = 原样回传的掩码，保留真 Key
            if "*" not in incoming:
                cfg["api_key"] = incoming
        if isinstance(patch.get("enable_web_search"), bool):
            cfg["enable_web_search"] = patch["enable_web_search"]
        # 提示词：前端把「恢复默认」表达成传空字符串，落库即空 = 用内置那份。
        # 超长直接拒，不静默截断 —— 悄悄砍掉用户写的最后一段比报错更难受。
        for key in ("system_prompt", "structure_hint"):
            if key in patch:
                val = str(patch.get(key) or "")
                if len(val) > PROMPT_MAX_CHARS:
                    raise AIConfigError(
                        f"提示词太长（{len(val)} 字符），上限 {PROMPT_MAX_CHARS} 字符。"
                        "过长的提示词每次调用都要按输入 token 计费。")
                cfg[key] = val
        _write(cfg)
        return public_config()


def _write(cfg):
    """原子写：先写 tmp 再 replace，避免容器重启读到半截 JSON。"""
    os.makedirs(db.DATA_DIR, exist_ok=True)
    tmp = AI_CONFIG_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(cfg, fh, ensure_ascii=False, indent=1)
    os.replace(tmp, AI_CONFIG_PATH)


# ---------------------------------------------------------------- 现场情报

def _recent_days(conn, end_day, count=7):
    """最近 N 个**真有快照**的自然日（升序）。

    不能直接写「今天往前数 7 天」：库里可能断采过，那样窗口里塞满空日子，
    「起跳日」就无从判断了。
    """
    rows = conn.execute(
        """SELECT DISTINCT substr(collected_at, 1, 10) AS d FROM snapshots
           WHERE substr(collected_at, 1, 10) <= ?
           ORDER BY d DESC LIMIT ?""",
        (end_day, count),
    ).fetchall()
    return sorted(r["d"] for r in rows)


def _latest_row(conn, game_name):
    return conn.execute(
        """SELECT g.*, s.collected_at AS snapshot_collected_at
           FROM game_metrics g JOIN snapshots s ON s.id = g.snapshot_id
           WHERE g.game_name = ?
           ORDER BY s.collected_at DESC, s.id DESC LIMIT 1""",
        (game_name,),
    ).fetchone()


def _top_titles(conn, game_name, rounds=2, per_platform=5):
    """最近 N 轮快照里，三平台各自的头部直播间标题（跨轮去重）。

    这是**第一手现场证据**：游戏官方公告往往滞后几天，而主播改标题是即时的
    —— 「新赛季冲榜」「限时联动」「XX 联动开启」这类字眼直接指向异动诱因，
    比任何二手的新闻检索都准。
    """
    sids = [
        r["snapshot_id"] for r in conn.execute(
            """SELECT g.snapshot_id, MAX(s.collected_at) AS t
               FROM game_metrics g JOIN snapshots s ON s.id = g.snapshot_id
               WHERE g.game_name = ?
               GROUP BY g.snapshot_id
               ORDER BY t DESC LIMIT ?""",
            (game_name, rounds),
        ).fetchall()
    ]
    out = {p: [] for p in db.PLATFORMS}
    if not sids:
        return out
    q = ",".join("?" * len(sids))
    rows = conn.execute(
        f"""SELECT platform, streamer_name, room_title, room_heat
            FROM top_streamers
            WHERE game_name = ? AND snapshot_id IN ({q})
            ORDER BY room_heat DESC""",
        (game_name, *sids),
    ).fetchall()
    seen = set()   # 全局去重：同一句标题在三个平台各出现一次是同一起事件，
                   # 按平台去重会让它重复占掉三行，白烧 Token 还稀释重点。
    for r in rows:
        p = r["platform"]
        if p not in out:
            continue
        title = (r["room_title"] or "").strip()
        if not title or title in seen or len(out[p]) >= per_platform:
            continue
        seen.add(title)
        out[p].append({
            "title": title,
            "streamer": (r["streamer_name"] or "").strip() or None,
            "heat": int(r["room_heat"] or 0),
        })
    return out


def _trajectory(briefs, game_name):
    """近 N 日的轨迹，并找出「起跳日」与爆发倍数。

    爆发倍数的口径与 server._burst_ratio 一致：日均房间倍数与全品类名次折数
    取较大者。为什么不用峰值房间：峰值只要某天有个大主播开播就虚高（实测
    蓝色星原首日峰值 265 间、当天中位只有 5 间），拿它算增长会得出「体量没变」
    的错误结论。起点不足 1 间时不给倍数 —— 从 0 到 200 间不是「200 倍」，
    那是「从无到有」。
    """
    points = []
    for day in sorted(briefs):
        item = (briefs.get(day) or {}).get(game_name)
        if not item:
            continue
        points.append({
            "day": day,
            "avg_score": item["avg_score"],
            "avg_rooms": item["avg_rooms"],
            "peak_rooms": item["peak_rooms"],
            "all_rank": item.get("all_rank"),
            "samples": item["samples"],
        })
    if not points:
        return {"points": [], "jump_day": None, "basis": None, "burst_ratio": None}

    # 起跳日：相对前一个观测日，名次提升最多（或体量放大最多）的那天。
    # 只有一天的观测时不猜，jump_day 留 None 让模型知道「轨迹太短」。
    jump_day, basis, ratio = None, None, None
    for prev, cur in zip(points, points[1:]):
        candidates = []
        s_rooms, e_rooms = prev["avg_rooms"], cur["avg_rooms"]
        if s_rooms >= 1 and e_rooms > 0:
            candidates.append(("日均房间数", round(e_rooms / s_rooms, 2)))
        s_rank, e_rank = prev.get("all_rank"), cur.get("all_rank")
        if s_rank and e_rank:
            candidates.append(("全品类名次", round(s_rank / e_rank, 2)))
        if not candidates:
            continue
        label, best = max(candidates, key=lambda x: x[1])
        if ratio is None or best > ratio:
            jump_day, basis, ratio = cur["day"], label, best
    return {
        "points": points,
        "jump_day": jump_day,
        "basis": basis,
        # 倍数低于 1 说明当天是往下走的，别把它当「爆发」报给用户
        "burst_ratio": ratio if (ratio or 0) > 1 else None,
    }


def build_game_context(conn, game_name, end_day=None):
    """组装喂给模型的现场情报（也原样存进 context_json 便于事后复盘）。

    只放**可核验的事实**：分数、房间、名次、平台构成、直播间标题。任何需要
    推断的东西留给模型去写，不要在这里塞结论 —— 否则模型会逐字复述我们
    自己的猜测，看起来很有条理，实际没有任何新信息。
    """
    today = end_day or db.now_iso()[:10]
    row = _latest_row(conn, game_name)
    if row is None:
        raise AIConfigError(f"数据库里还没有「{game_name}」的任何采集记录")

    days = _recent_days(conn, today, 7)
    briefs = daily.build_day_briefs(conn, days) if days else {}
    traj = _trajectory(briefs, game_name)

    total_rooms = int(row["total_rooms"] or 0)
    platforms = {}
    for p in db.PLATFORMS:
        rooms = int(row[f"{p}_rooms"] or 0)
        platforms[p] = {
            "label": db.PLATFORM_LABEL[p],
            "rooms": rooms,
            "heat": int(row[f"{p}_heat"] or 0),
            "rank": row[f"{p}_rank"],
            "room_share": round(rooms / total_rooms, 3) if total_rooms else 0,
        }
    # 房间最集中的平台：用于判断「是全网破圈还是单平台带动」
    top_platform = max(platforms.items(), key=lambda kv: kv[1]["rooms"])[0] if platforms else None

    return {
        "game_name": game_name,
        "as_of": today,
        "latest": {
            "collected_at": row["snapshot_collected_at"],
            "category": row["category"],
            "category_label": db.CATEGORY_LABEL.get(row["category"], row["category"]),
            "dual_end": db.is_dual_end(game_name, row["category"]),
            "composite_score": round(row["composite_score"] or 0, 4),
            "heat_share": round(row["heat_share"] or 0, 4),
            "rank": row["rank"],
            "all_rank": (traj["points"][-1]["all_rank"] if traj["points"] else None),
            "total_rooms": total_rooms,
            "total_heat": int(row["total_heat"] or 0),
            "top3_ratio": round(row["top3_ratio"] or 0, 4),
            "platform_count": int(row["platform_count"] or 0),
        },
        "platforms": platforms,
        "top_platform": top_platform,
        "trajectory": traj,
        "top_room_titles": _top_titles(conn, game_name),
    }


# ---------------------------------------------------------------- 提示词

SYSTEM_PROMPT = (
    "你是一名资深的中国游戏行业分析师，长期跟踪 PC 网游 / 手游 / 单机的直播热度。"
    "你的任务不是复述数据，而是解释数据背后的原因：结合你的行业知识和联网检索到的"
    "公开信息，指出这款游戏此刻发生异动的具体诱因。\n"
    "输出纪律（违反即为不合格）：\n"
    "1. 只写有依据的内容。检索不到就明说「公开信息有限」，绝不允许编造公告、"
    "编造版本号、编造上线时间。\n"
    "2. 用户会给你量化的异动轨迹与直播间的实时标题，这些是第一手证据；"
    "你检索到的新闻/公告是第二手证据。两者矛盾时以用户数据为准，并在对应条目末尾"
    "注明矛盾点。\n"
    "3. **这是情报清单，不是文章。** 全文总字数（含标点）严格控制在 250~320 字之间，"
    "禁止写大段长文，禁止开场铺垫，禁止总结陈词。\n"
    "4. 每条要点只写 1~2 句短句，直击核心结论。能用一个数字说清就不写一句话。\n"
    "5. 强制使用 Markdown 列表分行展示（`1.` 有序编号 或 `-` 项目符号），"
    "一条一行，绝不允许把多条要点揉进同一段落。\n"
    "6. 每条要点必须以 `**加粗短语**：` 开头，先用加粗短语提炼结论，再跟说明与证据。\n"
    "7. 中文输出，不要客套，不要「综上所述」。"
)

# 固定三段结构：前端用同一个微型 Markdown 渲染器画出三块，段名稳定才能折叠/定位。
# 参考信源**不**在这里列：接口已把检索结果解析成 sources 结构化返回，前端在正文
# 下方单独渲染一块。让模型在正文再抄一遍，页面上就是两份一模一样的列表。
STRUCTURE_HINT = """请严格按以下三段输出（用 Markdown 的二级标题 `##` 分隔，不要加其他段落）。
总量 250~320 字，每条要点都以 `**加粗短语**：` 开头，一行一条，不许写成段落。

## 游戏档案速览
用 3 条 `-` 项目符号，每条一行，格式 `- **维度**：内容`：
- **研发/发行**：研发商与发行商
- **类型/多端**：游戏类型、是否手游/端游/双端
- **运营阶段**：首曝 / 限量测试 / 公测 / 新赛季 / 联动档期，并点出当前关键节点

## 本次异动核心诱因
用 `1.` `2.` `3.` 有序编号逐条列出，最多 3~4 条，每条一行，格式
`1. **核心原因**：一句话解释 + 证据支撑`（引用我给的数据或检索到的公告）。
按影响从大到小排序；数据矛盾或把握程度直接附在对应条目末尾，
如「（日志显示 11-28 起量，与公告 11-26 有时间差）」或「（把握中等）」。

## 跨平台热度特征
用 2 条 `-` 项目符号，每条一行，格式 `- **特征结论**：数据支撑`：
- 第 1 条定性平台分布结构（哪个平台是主引擎、占比多少、是否单平台驱动）
- 第 2 条定性头部集中度与热度稳定性（top3_ratio 高低、是否靠少数大主播撑起）
"""


def _format_context(ctx):
    """把情报渲染成模型好读的紧凑文本（比裸 JSON 省 token 且更易引用）。"""
    lt = ctx["latest"]
    lines = [
        f"游戏：{ctx['game_name']}（{lt['category_label']}"
        f"{' · 双端' if lt['dual_end'] else ''}）",
        f"数据截止：{ctx['as_of']}（最新一轮采集 {lt['collected_at']}）",
        "",
        "【当前指标】",
        f"- 复合分 {lt['composite_score']}，均衡人气指数 {lt['heat_share']}，"
        f"主榜名次 {lt['rank'] or '未上榜'}，全品类名次 {lt['all_rank'] or '未上榜'}",
        f"- 开播房间 {lt['total_rooms']} 间，总人气 {lt['total_heat']}，"
        f"头部集中度 top3 {round(lt['top3_ratio'] * 100, 1)}%，"
        f"覆盖 {lt['platform_count']}/3 个平台",
        "",
        "【三平台构成】",
    ]
    for p, pf in ctx["platforms"].items():
        lines.append(
            f"- {pf['label']}：{pf['rooms']} 间（占 {round(pf['room_share'] * 100, 1)}%），"
            f"人气 {pf['heat']}，平台内名次 {pf['rank'] or '—'}")
    if ctx.get("top_platform"):
        lines.append(f"- 房间最集中的平台：{ctx['platforms'][ctx['top_platform']]['label']}")

    traj = ctx["trajectory"]
    lines.append("")
    lines.append(f"【近 {len(traj['points'])} 日轨迹】（日均房间数为去重后的开播间数）")
    for pt in traj["points"]:
        lines.append(
            f"- {pt['day']}：中位分 {pt['avg_score']}，日均 {pt['avg_rooms']} 间，"
            f"峰值 {pt['peak_rooms']} 间，全品类第 {pt['all_rank'] or '—'} 名"
            f"（{pt['samples']} 轮采样）")
    if traj["jump_day"]:
        # 注意别在 f-string 里再嵌同引号的 f-string：容器基础镜像是
        # python:3.11-slim，那种写法 3.12+ 才合法，线上会直接 SyntaxError。
        fold = f"，约 {traj['burst_ratio']} 倍" if traj["burst_ratio"] else ""
        lines.append(
            f"- 判断起跳日：{traj['jump_day']}（依据：{traj['basis']}{fold}）")
    else:
        lines.append("- 轨迹太短或无明显跃升：无法自动定位起跳日，请自行从上面的数值判断")

    lines.append("")
    lines.append("【直播间实时标题】（最近两轮采集，跨平台去重后的头部房间）")
    any_title = False
    for p, items in ctx["top_room_titles"].items():
        if not items:
            continue
        any_title = True
        label = db.PLATFORM_LABEL[p]
        for it in items:
            who = f"（{it['streamer']}）" if it["streamer"] else ""
            lines.append(f"- {label}｜{it['title']}{who}")
    if not any_title:
        lines.append("- 暂无头部直播间标题数据")

    lines.append("")
    lines.append(
        f"今天是 {ctx['as_of']}。检索时请优先看最近 7 天的信息，"
        "注意区分「已经在发生的事」和「未来的计划」。")
    return "\n".join(lines)


def _build_messages(ctx, cfg=None):
    """组装消息。提示词取用户配置，留空则用内置那份。"""
    cfg = cfg or {}
    system = (cfg.get("system_prompt") or "").strip() or SYSTEM_PROMPT
    hint = (cfg.get("structure_hint") or "").strip() or STRUCTURE_HINT
    return [
        {"role": "system", "content": system},
        {"role": "user", "content": _format_context(ctx) + "\n\n" + hint},
    ]


def sample_context():
    """一份示例情报，只为「预览提示词」用。

    为什么不在预览时读真库：预览要能随时打开、不该依赖当前是否有采集数据，
    也不该为了看一眼提示词去开库。数字是虚构的，但结构与真实情报完全一致
    —— 用户看到的就是模型真正收到的那套字段。
    """
    return {
        "game_name": "示例游戏：星轨远征",
        "as_of": "2026-11-29",
        "latest": {
            "collected_at": "2026-11-29T13:00:00+08:00",
            "category": "pc_online",
            "category_label": "网游",
            "dual_end": False,
            "composite_score": 2.7351,
            "heat_share": 3.1042,
            "rank": 6,
            "all_rank": 9,
            "total_rooms": 186,
            "total_heat": 512340,
            "top3_ratio": 0.7821,
            "platform_count": 3,
        },
        "platforms": {
            "douyu": {"label": db.PLATFORM_LABEL["douyu"], "rooms": 62, "heat": 180230,
                      "rank": 8, "room_share": 0.333},
            "huya": {"label": db.PLATFORM_LABEL["huya"], "rooms": 71, "heat": 201480,
                     "rank": 5, "room_share": 0.382},
            "bili": {"label": db.PLATFORM_LABEL["bili"], "rooms": 53, "heat": 130630,
                     "rank": 11, "room_share": 0.285},
        },
        "top_platform": "huya",
        "trajectory": {
            "points": [
                {"day": "2026-11-26", "avg_score": 0.1842, "avg_rooms": 12.4,
                 "peak_rooms": 41, "all_rank": 88, "samples": 4},
                {"day": "2026-11-27", "avg_score": 0.2130, "avg_rooms": 14.1,
                 "peak_rooms": 46, "all_rank": 81, "samples": 4},
                {"day": "2026-11-28", "avg_score": 2.4188, "avg_rooms": 172.6,
                 "peak_rooms": 203, "all_rank": 11, "samples": 5},
                {"day": "2026-11-29", "avg_score": 2.7351, "avg_rooms": 186.0,
                 "peak_rooms": 210, "all_rank": 9, "samples": 5},
            ],
            "jump_day": "2026-11-28",
            "basis": "日均房间数",
            "burst_ratio": 12.24,
        },
        "top_room_titles": {
            "douyu": [{"title": "新版本上线 开荒第一梯队", "streamer": "示例主播A", "heat": 88000}],
            "huya": [{"title": "赛季更新 全网首播", "streamer": "示例主播B", "heat": 96000}],
            "bili": [{"title": "联动活动解析 + 抽卡实测", "streamer": "示例主播C", "heat": 52000}],
        },
    }


def preview_messages(draft=None):
    """给前端看的完整提示词：用示例数据 + 当前（或草稿）配置拼一遍。

    数据段（user message 前半）是程序用实时数据算出来的，所以不开放编辑；
    但整段内容必须让用户看得见 —— 否则「提示词可以改」就成了半句空话。
    """
    cfg = dict(load_config())
    for key in ("system_prompt", "structure_hint"):
        if isinstance((draft or {}).get(key), str):
            cfg[key] = draft[key]
    msgs = _build_messages(sample_context(), cfg)
    return [
        {"role": m["role"], "content": m["content"],
         "source": "用户配置" if (m["role"] == "system"
                                 and (cfg.get("system_prompt") or "").strip())
                   else ("内置默认" if m["role"] == "system" else "程序拼装 + 输出结构")}
        for m in msgs
    ]


# ---------------------------------------------------------------- 计费

def _bj_now(ts=None):
    """当前北京时间。优先用 zoneinfo，退化到固定 UTC+8（无夏令时，等值）。"""
    if ts is None:
        if _BJ is not None:
            return datetime.now(_BJ)
        from datetime import timedelta, timezone
        return datetime.now(timezone(timedelta(hours=8)))
    return ts


def price_tier(at=None):
    """判断此刻属于高峰还是空闲档。

    官方定义：北京时间周一至周五 9:00-12:00、14:00-18:00 为高峰，其余
    （含周末与法定节假日）为高峰价的一半。这里只能判周末与时段 —— 法定
    节假日没有可查的放假表，会按工作日算成高峰，属于已知的偏高估计
    （宁可多报，不要少报）。
    """
    t = _bj_now(at)
    weekday_peak = t.weekday() < 5          # 0=周一 … 4=周五
    in_hours = (9 <= t.hour < 12) or (14 <= t.hour < 18)
    return "peak" if (weekday_peak and in_hours) else "idle"


def _rates(model):
    """取该模型单价；未知模型回落到 flash 价（最常见，也避免显示 0 元误导）。"""
    name = (model or "").strip().lower()
    name = _MODEL_ALIAS.get(name, name)
    for key, table in PRICING.items():
        if name == key or name.startswith(key):
            return table, key
    return PRICING["deepseek-flash"], "deepseek-flash"


def compute_cost(model, prompt_tokens, cached_tokens, completion_tokens, at=None):
    """按官方价目算这一次调用的人民币花费。

    `prompt_tokens` 是输入总量，其中 `cached_tokens` 命中上下文缓存（便宜
    两个数量级），剩下的按「未命中」价。缺 usage 时上游可能不计费/未返回，
    此时一律记 0，不要拿估算值冒充账单。
    """
    prompt_tokens = max(int(prompt_tokens or 0), 0)
    cached_tokens = min(max(int(cached_tokens or 0), 0), prompt_tokens)
    completion_tokens = max(int(completion_tokens or 0), 0)
    table, _ = _rates(model)
    tier = price_tier(at)
    rate = table[tier]
    miss = prompt_tokens - cached_tokens
    cost = (miss * rate["in_miss"]
            + cached_tokens * rate["in_hit"]
            + completion_tokens * rate["out"]) / 1_000_000
    return round(cost, 8), tier


def _usage_from(payload, model, at=None):
    """从响应里取用量并折算成钱。

    字段名以官方文档为准（已核对）：usage.prompt_tokens / completion_tokens /
    total_tokens，缓存命中数在 usage.prompt_cache_hit_tokens（旧版中转也放
    prompt_tokens_details.cached_tokens，两处都认）。上游没给 usage 时返回
    全 0 —— 那说明我们确实无从得知花了多少，不该编。
    """
    u = (payload or {}).get("usage") or {}
    if not isinstance(u, dict):
        u = {}
    prompt = int(u.get("prompt_tokens") or 0)
    completion = int(u.get("completion_tokens") or 0)
    total = int(u.get("total_tokens") or (prompt + completion))
    cached = u.get("prompt_cache_hit_tokens")
    if cached is None:
        details = u.get("prompt_tokens_details") or {}
        cached = details.get("cached_tokens") if isinstance(details, dict) else None
    cached = int(cached or 0)
    cost, tier = compute_cost(model, prompt, cached, completion, at=at)
    return {
        "prompt_tokens": prompt,
        "cached_tokens": cached,
        "completion_tokens": completion,
        "total_tokens": total,
        "cost_cny": cost,
        "price_tier": tier,
    }


# ---------------------------------------------------------------- 响应解析

_URL_RE = re.compile(r"https?://[^\s\)\]]+")


def _parse_sources(payload):
    """从响应里抠出可点击信源。

    三处都可能有，且不同协议/中转给的结构不一样，所以按 权威→兜底 依次找：
      1. message.annotations 里的 url_citation（Chat Completions 的引用）
      2. message.server_tool_calls[].sources（检索工具原始结果，带标题与站点）
      3. 正文里裸写的 Markdown 链接（模型自己写的，最常见也最保险）
    按 URL 去重，先入为主 —— 前者带官方标题，后者只有模型写的文字。
    """
    out, seen = [], set()

    def push(url, title=None, site=None):
        url = (url or "").strip()
        if not url.startswith("http") or url in seen:
            return
        seen.add(url)
        out.append({
            "url": url,
            "title": (title or "").strip() or url,
            "site": (site or "").strip() or None,
        })

    msg = _message(payload)
    for ann in (msg.get("annotations") or []):
        if not isinstance(ann, dict):
            continue
        cit = ann.get("url_citation") or ann
        if isinstance(cit, dict):
            push(cit.get("url"), cit.get("title"))

    for call in (msg.get("server_tool_calls") or msg.get("server_tool_use") or []):
        if not isinstance(call, dict):
            continue
        for src in (call.get("sources") or []):
            if isinstance(src, dict):
                push(src.get("url"), src.get("title"), src.get("site_name"))
        page = call.get("page")
        if isinstance(page, dict):
            push(page.get("url"), page.get("title"))

    content = msg.get("content") or ""
    # 标题允许嵌一层方括号（`[[蓝原] 更新公告](url)`），与前端 mdInline 同一条规则。
    # 这里漏抓就等于底部信源列表凭空少几条，而正文里明明写了。
    for m in re.finditer(r"\[((?:[^\[\]\n]|\[[^\]\n]*\]){1,200})\]\((https?://[^\s\)]+)\)",
                         content):
        push(m.group(2), m.group(1))
    return out


def _message(payload):
    try:
        return payload["choices"][0]["message"] or {}
    except (KeyError, IndexError, TypeError):
        return {}


def _content(payload):
    msg = _message(payload)
    text = msg.get("content")
    if isinstance(text, list):
        # 少数中转会把 content 拆成 block 数组，拼回纯文本
        parts = []
        for block in text:
            if isinstance(block, dict) and block.get("type") in (None, "text"):
                parts.append(str(block.get("text") or ""))
            elif isinstance(block, str):
                parts.append(block)
        text = "".join(parts)
    return (text or "").strip()


# ---------------------------------------------------------------- 调用

def _endpoint(base_url):
    base = (base_url or DEFAULTS["base_url"]).strip().rstrip("/")
    if base.endswith("/chat/completions"):
        return base
    return base + "/chat/completions"


def _post(cfg, messages, with_tools):
    body = {
        "model": cfg["model"],
        "messages": messages,
        "stream": False,
        # 关掉 thinking：默认开启时联网搜索会变成多轮深度搜索，45s 兜不住
        "thinking": _THINKING_OFF,
        "max_tokens": 2000,
    }
    if with_tools:
        body["tools"] = [{"type": "deepseek_web_search"}]
    resp = requests.post(
        _endpoint(cfg["base_url"]),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {cfg['api_key']}",
        },
        json=body,
        timeout=REQUEST_TIMEOUT,
    )
    return resp


def _call_model(cfg, messages):
    """发请求；工具不被支持时降级重试一次（兼容第三方中转）。"""
    want_tools = bool(cfg.get("enable_web_search"))
    try:
        resp = _post(cfg, messages, want_tools)
    except requests.Timeout as exc:
        raise AIRequestError(
            f"上游 {REQUEST_TIMEOUT}s 未返回，可能是联网检索太慢；"
            "可以稍后重试，或在设置里关掉联网搜索") from exc
    except requests.RequestException as exc:
        raise AIRequestError(f"请求上游失败：{exc}") from exc

    if want_tools and resp.status_code == 400:
        # 400 十有八九是「不认识 deepseek_web_search 或 thinking 字段」。
        # 去掉 tools 再试一次：宁可拿到没联网的归因，也不要整个功能不可用。
        detail = (resp.text or "")[:300]
        try:
            resp = _post(cfg, messages, False)
        except requests.RequestException as exc:
            raise AIRequestError(f"请求上游失败：{exc}") from exc
        if resp.status_code >= 400:
            raise AIRequestError(
                f"上游返回 {resp.status_code}：{(resp.text or detail)[:300]}")

    if resp.status_code in (401, 403):
        raise AIRequestError(
            f"API Key 被拒绝（HTTP {resp.status_code}）。请在设置里检查 Key 是否正确、"
            f"是否有该模型的权限。上游原文：{(resp.text or '')[:200]}")
    if resp.status_code >= 400:
        raise AIRequestError(f"上游返回 {resp.status_code}：{(resp.text or '')[:300]}")

    try:
        payload = resp.json()
    except ValueError as exc:
        raise AIRequestError("上游返回的不是 JSON，无法解析") from exc

    text = _content(payload)
    # 用量在**能解析出正文之后**才算：走到这里说明上游确实完成了这次生成，
    # usage 就是这次真实扣费的依据。文本为空但 usage 有值时也照样记账（见
    # 下面的异常分支），因为那些 token 已经花出去了。
    usage = _usage_from(payload, cfg["model"])
    if not text:
        reason = ((payload.get("choices") or [{}])[0] or {}).get("finish_reason")
        if reason == "content_filter":
            raise AIRequestError("上游内容审核拒绝了这次归因请求，请换个问法或稍后重试",
                                 usage=usage)
        raise AIRequestError("上游返回了空内容（内容可能被审核拦截）", usage=usage)
    return text, _parse_sources(payload), usage


# ---------------------------------------------------------------- 对外主函数

def analyze_game(conn, game_name, force=False, day=None):
    """生成（或复用当日缓存的）归因报告。

    `force=True` 会无视缓存重新检索并覆盖当日那一行 —— 归因结论应当与当天数据
    对应，留一串历史版本只会让人分不清哪份是当前的，所以用 UPSERT 覆盖而不是
    追加。
    """
    game_name = (game_name or "").strip()
    if not game_name:
        raise AIConfigError("游戏名不能为空")
    today = day or db.now_iso()[:10]

    if not force:
        cached = db.get_ai_explanation(conn, game_name, today)
        if cached:
            return {**cached, "cached": True}

    cfg = load_config()
    if not cfg["api_key"]:
        raise AIConfigError("还没有配置 DeepSeek API Key，请点右上角「⚙ 系统设置」→"
                            "「AI 归因设置」填写后保存")

    ctx = build_game_context(conn, game_name, end_day=today)
    try:
        text, sources, usage = _call_model(cfg, _build_messages(ctx, cfg))
    except AIRequestError as exc:
        # 失败也记账：被审核拦下/返回空内容时 token 已经烧掉了，且上游可能
        # 照样扣费。`ok=0` 区别于成功流水，账单才对得上。
        if exc.usage:
            db.save_ai_usage(conn, game_name, cfg["model"],
                             {**exc.usage, "ok": False}, day=today)
        raise

    saved = db.save_ai_explanation(
        conn, game_name, today, cfg["model"], text,
        sources=sources, context=ctx, usage=usage,
    )
    # 流水单独记一笔（不随 force 覆盖而消失）
    db.save_ai_usage(conn, game_name, cfg["model"], usage, day=today)
    return {**saved, "cached": False}


if __name__ == "__main__":
    # 手工探路：不联网，只打印会喂给模型的情报，确认口径对不对。
    with db.connect() as c:
        for name in ("蓝色星原：旅谣",):
            print(json.dumps(build_game_context(c, name), ensure_ascii=False, indent=1))