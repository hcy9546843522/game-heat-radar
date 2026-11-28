# -*- coding: utf-8 -*-
"""
game-heat-radar / db.py
=======================
SQLite 时序库 `data/radar.db` 的建表与读写封装。

四张表：
  * snapshots          每轮采集的时间戳、请求数、耗时、覆盖房间数
  * game_metrics       每轮每款游戏的归一化指标 + 三平台分项 + 排名升降
  * top_streamers      每轮每平台 Top10 头部直播间明细（主播名 / 标题 / 人气 / 链接）
  * dark_horse_events  每轮算出的黑马异动事件

设计要点：
  * 每次操作新建连接，避免 FastAPI 多线程共享 sqlite3 连接；
  * WAL 模式 + busy_timeout，让「后台采集写」与「前端查询读」互不阻塞；
  * 全部时间用 ISO8601 字符串（UTC+8）存储，便于字符串排序即时间排序。
"""

import json
import os
import re
import sqlite3
import unicodedata
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
DB_PATH = os.path.join(DATA_DIR, "radar.db")

TZ_CN = timezone(timedelta(hours=8))

# 品类标准码 ← 采集侧中文品类
CATEGORY_CODE = {"网游": "pc_online", "单机": "pc_single", "手游": "mobile"}
CATEGORY_LABEL = {
    "pc_online": "PC 网游",
    "pc_single": "PC 单机",
    "mobile": "手游",
}
PLATFORMS = ("douyu", "huya", "bili")
PLATFORM_LABEL = {"douyu": "斗鱼", "huya": "虎牙", "bili": "B站"}
PLATFORM_WEIGHT = {"douyu": 0.35, "huya": 0.35, "bili": 0.30}

# 平台分区的「兜底桶」：B站/虎牙会把归类不了的分区直接叫「其他手游」
# 「其他网游」「其他射击」。它们是一堆游戏的合集，不是某一款游戏，混进榜单
# 会实打实占掉真实游戏的名次（实测「其他手游」排到第 40 名）。
# 判定放在这里而不是采集侧单点：历史库里已经躺着这些名字，读取时必须也能滤掉。
BUCKET_PREFIXES = ("其他", "其它")


def is_bucket_name(name):
    """平台兜底分区（其他手游 / 其他网游 / 其他射击 …）不是游戏。"""
    return (name or "").strip().startswith(BUCKET_PREFIXES)


# ---------------------------------------------------------------- 双端判定

# 双端 = 官方同时提供 PC 客户端与移动客户端（模拟器能玩不算）。
#
# 为什么必须是显式名单而不是从平台分区推：实测原神 / 崩坏：星穹铁道 /
# 绝区零 / 鸣潮这些真正的双端游戏，斗鱼、虎牙、B 站 三家**一致**把它们的
# 直播间归进「手游」分区（直播基本发生在手游分区），零分歧 —— 任何基于
# 「平台品类投票不一致」的规则都识别不出来。
#
# 少数能被投票认出来的（三角洲行动、暗区突围、QQ飞车、三国杀，手游 1 票
# vs 网游 2 票）也已收进名单；反过来 1:1 弱分歧的（永劫无间手游、解限机、
# 逆战：未来）实测全是纯端游，不能作为证据。
DUAL_END_NAMES = (
    "原神", "崩坏：星穹铁道", "绝区零", "鸣潮", "无限暖暖",
    "燕云十六声", "明日方舟：终末地", "异环", "三角洲行动",
    "暗区突围", "QQ飞车", "三国杀", "第五人格", "幻塔",
    "尘白禁区", "战双帕弥什", "重返未来1999", "射雕",
    "七日世界", "龙息神寂", "无限机兵",
)


def norm_name(name):
    """名称归一化：NFKC + 小写 + 去标点空白，用于名单比对。"""
    s = unicodedata.normalize("NFKC", name or "").lower()
    return re.sub(r"[\s\u3000·・:：,，。。、\-—_/\\|()（）\[\]【】'\"“”!！?？+&]+", "", s)


_DUAL_END_KEYS = {norm_name(x) for x in DUAL_END_NAMES}


def is_dual_end(name, category=None):
    """这款游戏是否双端。

    判定放在这里（而非落库）有两个理由：
      * 它是名单派生的静态属性，不由某轮采集决定 —— 存进 game_metrics 就会
        在改名单后与旧行不一致，只能靠重算历史来修；
      * 读取侧（server / daily）需要它给前端打标签，历史库里的旧快照也要
        立刻按最新名单生效。
    单机不参与：单机的对立面是「有没有移动端」，与端游/手游的二分不是一回事。
    """
    if category == "pc_single":
        return False
    return norm_name(name) in _DUAL_END_KEYS

SCHEMA = """
CREATE TABLE IF NOT EXISTS snapshots (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    collected_at   TEXT    NOT NULL,
    requests       INTEGER NOT NULL DEFAULT 0,
    duration_sec   REAL    NOT NULL DEFAULT 0,
    total_rooms    INTEGER NOT NULL DEFAULT 0,
    total_games    INTEGER NOT NULL DEFAULT 0,
    main_count     INTEGER NOT NULL DEFAULT 0,
    filtered_count INTEGER NOT NULL DEFAULT 0,
    source         TEXT    NOT NULL DEFAULT 'collect'
);
CREATE INDEX IF NOT EXISTS idx_snapshots_time ON snapshots(collected_at);

CREATE TABLE IF NOT EXISTS game_metrics (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    snapshot_id     INTEGER NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE,
    game_name       TEXT    NOT NULL,
    category        TEXT    NOT NULL,
    is_qualified    INTEGER NOT NULL DEFAULT 1,
    composite_score REAL    NOT NULL DEFAULT 0,
    heat_share      REAL    NOT NULL DEFAULT 0,
    rank            INTEGER,
    total_rooms     INTEGER NOT NULL DEFAULT 0,
    total_heat      INTEGER NOT NULL DEFAULT 0,
    top3_ratio      REAL    NOT NULL DEFAULT 0,
    platform_count  INTEGER NOT NULL DEFAULT 0,
    douyu_rooms     INTEGER DEFAULT 0,
    douyu_heat      INTEGER DEFAULT 0,
    douyu_rank      INTEGER,
    huya_rooms      INTEGER DEFAULT 0,
    huya_heat       INTEGER DEFAULT 0,
    huya_rank       INTEGER,
    bili_rooms      INTEGER DEFAULT 0,
    bili_heat       INTEGER DEFAULT 0,
    bili_rank       INTEGER,
    rank_delta      INTEGER,
    score_growth_pct REAL,
    single_votes    INTEGER NOT NULL DEFAULT 0,
    mobile_votes    INTEGER NOT NULL DEFAULT 0,
    net_votes       INTEGER NOT NULL DEFAULT 0,
    UNIQUE(snapshot_id, game_name)
);
CREATE INDEX IF NOT EXISTS idx_gm_snapshot ON game_metrics(snapshot_id);
CREATE INDEX IF NOT EXISTS idx_gm_game     ON game_metrics(game_name);

CREATE TABLE IF NOT EXISTS top_streamers (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    snapshot_id   INTEGER NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE,
    game_name     TEXT    NOT NULL,
    platform      TEXT    NOT NULL,
    position      INTEGER NOT NULL DEFAULT 0,
    streamer_name TEXT,
    room_title    TEXT,
    room_heat     INTEGER NOT NULL DEFAULT 0,
    room_url      TEXT
);
CREATE INDEX IF NOT EXISTS idx_ts_lookup ON top_streamers(snapshot_id, game_name);

CREATE TABLE IF NOT EXISTS dark_horse_events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    snapshot_id  INTEGER REFERENCES snapshots(id) ON DELETE CASCADE,
    detected_at  TEXT    NOT NULL,
    game_name    TEXT    NOT NULL,
    badge_type   TEXT    NOT NULL,
    growth_rate  REAL,
    rank_change  INTEGER,
    reason_text  TEXT,
    day          TEXT,
    baseline_day TEXT
);
CREATE INDEX IF NOT EXISTS idx_dhe_time ON dark_horse_events(detected_at);

-- AI 归因报告：**按自然日缓存**，同日同游戏只存一份（UNIQUE 约束）。
-- 只在用户手动点击「联网检索」时写入，定时采集永不触碰这张表 —— 那是有
-- Token 成本的调用，绝不能挂在无人值守的路径上。
CREATE TABLE IF NOT EXISTS ai_explanations (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    game_name         TEXT    NOT NULL,
    day               TEXT    NOT NULL,      -- 归因所属自然日 YYYY-MM-DD
    model             TEXT    NOT NULL,
    summary_md        TEXT    NOT NULL,      -- 归因分析 Markdown 正文
    sources_json      TEXT    NOT NULL DEFAULT '[]',
    context_json      TEXT    NOT NULL DEFAULT '{}',
    -- 这一次归因（当前屏幕上这份）花了多少。重新检索会覆盖本行，所以
    -- 累计统计必须看下面的 ai_usage 流水，不能只对这些列求和。
    prompt_tokens     INTEGER NOT NULL DEFAULT 0,
    cached_tokens     INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    cost_cny          REAL    NOT NULL DEFAULT 0,
    created_at        TEXT    NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ai_game_day ON ai_explanations(game_name, day);

-- AI 用量流水：**每调用一次上游就追加一行**，永不覆盖。
-- 为什么不复用 ai_explanations：那张表是「按自然日缓存」，重新检索走 UPSERT
-- 覆盖同一行 —— 若累计用量从那里求和，用户点一次「重新检索」历史消耗就凭空
-- 少了一笔，越算越少。花出去的钱必须逐笔留痕。
CREATE TABLE IF NOT EXISTS ai_usage (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    day               TEXT    NOT NULL,      -- 调用发生时的自然日 YYYY-MM-DD
    created_at        TEXT    NOT NULL,
    game_name         TEXT    NOT NULL,
    model             TEXT    NOT NULL,
    prompt_tokens     INTEGER NOT NULL DEFAULT 0,
    cached_tokens     INTEGER NOT NULL DEFAULT 0,   -- 输入里命中上下文缓存的部分
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    total_tokens      INTEGER NOT NULL DEFAULT 0,
    cost_cny          REAL    NOT NULL DEFAULT 0,
    -- 价格档位快照（peak/idle）：单价会随官方调价和时段变化，事后看账单时
    -- 必须知道当时按哪个档算的，否则算出来的数没人能复核。
    price_tier        TEXT,
    ok                INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_ai_usage_day ON ai_usage(day);
"""

# CREATE TABLE IF NOT EXISTS 不会给既有库补列，这里登记「表 → 新增列」
MIGRATIONS = {
    "dark_horse_events": [("day", "TEXT"), ("baseline_day", "TEXT")],
    # heat_share：跨平台均衡人气指数（各平台内人气份额加权，消除三家人气
    # 虚拟货币量级差）。旧库没有这列，补上后由 recalc 回填历史快照。
    "game_metrics": [
        ("heat_share", "REAL NOT NULL DEFAULT 0"),
        # 品类投票：三个平台各自把这款游戏归进哪个分区，是采集到的事实。
        # 落库后前端才能解释「为什么这款被判成手游」，也便于回溯口径。
        # 双端不落库 —— 它由 db.is_dual_end 的名单派生，改名单后旧行不重算
        # 就会与读取侧不一致，索性只存事实、读取时派生。
        ("single_votes", "INTEGER NOT NULL DEFAULT 0"),
        ("mobile_votes", "INTEGER NOT NULL DEFAULT 0"),
        ("net_votes", "INTEGER NOT NULL DEFAULT 0"),
    ],
    # 用量计量是后加的：旧库里的归因行没有这几列，补上后旧行按 0 计 ——
    # 早于计量上线的那几次调用确实没记录下来，不要假装知道它们花了多少。
    "ai_explanations": [
        ("prompt_tokens", "INTEGER NOT NULL DEFAULT 0"),
        ("cached_tokens", "INTEGER NOT NULL DEFAULT 0"),
        ("completion_tokens", "INTEGER NOT NULL DEFAULT 0"),
        ("cost_cny", "REAL NOT NULL DEFAULT 0"),
    ],
}


def migrate(conn):
    """幂等地给旧库补齐后加的列。"""
    for table, cols in MIGRATIONS.items():
        have = {r["name"] for r in conn.execute(f"PRAGMA table_info({table})")}
        if not have:
            continue
        for name, decl in cols:
            if name not in have:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")
    # 依赖新列的索引必须等补列之后再建，否则旧库首次启动会报 no such column
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_dhe_day ON dark_horse_events(day, game_name)")


@contextmanager
def connect():
    """每次操作独立连接；WAL 让读写并发不互相阻塞。"""
    os.makedirs(DATA_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=15)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=15000")
        conn.execute("PRAGMA foreign_keys=ON")
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    with connect() as conn:
        conn.executescript(SCHEMA)
        migrate(conn)
    return DB_PATH


def now_iso():
    return datetime.now(TZ_CN).isoformat(timespec="seconds")


# ---------------------------------------------------------------- 写入

def insert_snapshot(conn, meta, source="collect"):
    """写入一轮快照，返回 snapshot_id。"""
    cur = conn.execute(
        """INSERT INTO snapshots
           (collected_at, requests, duration_sec, total_rooms,
            total_games, main_count, filtered_count, source)
           VALUES (?,?,?,?,?,?,?,?)""",
        (
            meta.get("collected_at") or now_iso(),
            int(meta.get("requests") or 0),
            float(meta.get("duration_sec") or 0),
            int(meta.get("total_rooms") or 0),
            int(meta.get("total_games") or 0),
            int(meta.get("main_count") or 0),
            int(meta.get("filtered_count") or 0),
            source,
        ),
    )
    return cur.lastrowid


def insert_game_metrics(conn, snapshot_id, rows):
    """批量写入某轮的游戏指标。rows 为 dict 列表。"""
    payload = []
    for r in rows:
        payload.append((
            snapshot_id, r["game_name"], r["category"],
            int(bool(r.get("is_qualified", True))),
            float(r.get("composite_score") or 0),
            float(r.get("heat_share") or 0),
            r.get("rank"),
            int(r.get("total_rooms") or 0),
            int(r.get("total_heat") or 0),
            float(r.get("top3_ratio") or 0),
            int(r.get("platform_count") or 0),
            int(r.get("douyu_rooms") or 0), int(r.get("douyu_heat") or 0), r.get("douyu_rank"),
            int(r.get("huya_rooms") or 0), int(r.get("huya_heat") or 0), r.get("huya_rank"),
            int(r.get("bili_rooms") or 0), int(r.get("bili_heat") or 0), r.get("bili_rank"),
            r.get("rank_delta"), r.get("score_growth_pct"),
            int(r.get("single_votes") or 0), int(r.get("mobile_votes") or 0),
            int(r.get("net_votes") or 0),
        ))
    conn.executemany(
        """INSERT OR REPLACE INTO game_metrics
           (snapshot_id, game_name, category, is_qualified, composite_score, heat_share, rank,
            total_rooms, total_heat, top3_ratio, platform_count,
            douyu_rooms, douyu_heat, douyu_rank,
            huya_rooms, huya_heat, huya_rank,
            bili_rooms, bili_heat, bili_rank,
            rank_delta, score_growth_pct,
            single_votes, mobile_votes, net_votes)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        payload,
    )


def insert_top_streamers(conn, snapshot_id, entries):
    """entries: [{game_name, platform, position, streamer_name, room_title, room_heat, room_url}]"""
    if not entries:
        return
    conn.executemany(
        """INSERT INTO top_streamers
           (snapshot_id, game_name, platform, position,
            streamer_name, room_title, room_heat, room_url)
           VALUES (?,?,?,?,?,?,?,?)""",
        [(
            snapshot_id, e["game_name"], e["platform"], int(e.get("position") or 0),
            e.get("streamer_name"), e.get("room_title"),
            int(e.get("room_heat") or 0), e.get("room_url"),
        ) for e in entries],
    )


def insert_dark_horses(conn, snapshot_id, events):
    if not events:
        return
    conn.executemany(
        """INSERT INTO dark_horse_events
           (snapshot_id, detected_at, game_name, badge_type,
            growth_rate, rank_change, reason_text, day, baseline_day)
           VALUES (?,?,?,?,?,?,?,?,?)""",
        [(
            snapshot_id, e.get("detected_at") or now_iso(), e["game_name"],
            e["badge_type"], e.get("growth_rate"), e.get("rank_change"),
            e.get("reason_text"), e.get("day"), e.get("baseline_day"),
        ) for e in events],
    )


def delete_dark_horses_by_day(conn, day):
    """清掉某一天已算出的异动，供「当天重算覆盖」使用。"""
    cur = conn.execute("DELETE FROM dark_horse_events WHERE day=?", (day,))
    return cur.rowcount


def delete_dark_horses_by_snapshot(conn, snapshot_id):
    cur = conn.execute(
        "DELETE FROM dark_horse_events WHERE snapshot_id=?", (snapshot_id,))
    return cur.rowcount


# ---------------------------------------------------------------- 读取

def latest_snapshot(conn):
    return conn.execute(
        "SELECT * FROM snapshots ORDER BY collected_at DESC, id DESC LIMIT 1"
    ).fetchone()


def snapshot_by_id(conn, sid):
    return conn.execute("SELECT * FROM snapshots WHERE id=?", (sid,)).fetchone()


def snapshot_count(conn):
    return conn.execute("SELECT COUNT(*) AS c FROM snapshots").fetchone()["c"]


def metrics_for_snapshot(conn, snapshot_id):
    return conn.execute(
        "SELECT * FROM game_metrics WHERE snapshot_id=? ORDER BY rank IS NULL, rank",
        (snapshot_id,),
    ).fetchall()


def snapshot_at_or_before(conn, iso_time, exclude_id=None):
    """取 <= 指定时间的最近一轮快照（用于「同时段」历史对比）。"""
    sql = "SELECT * FROM snapshots WHERE collected_at <= ?"
    args = [iso_time]
    if exclude_id is not None:
        sql += " AND id != ?"
        args.append(exclude_id)
    sql += " ORDER BY collected_at DESC, id DESC LIMIT 1"
    return conn.execute(sql, args).fetchone()


def earliest_snapshot(conn, exclude_id=None):
    sql = "SELECT * FROM snapshots"
    args = []
    if exclude_id is not None:
        sql += " WHERE id != ?"
        args.append(exclude_id)
    sql += " ORDER BY collected_at ASC, id ASC LIMIT 1"
    return conn.execute(sql, args).fetchone()


def metrics_map(conn, snapshot_id):
    """{game_name: row} —— 便于对比上一轮。"""
    rows = conn.execute(
        "SELECT * FROM game_metrics WHERE snapshot_id=?", (snapshot_id,)
    ).fetchall()
    return {r["game_name"]: r for r in rows}


def snapshots_between(conn, start_iso, end_iso=None, limit=400):
    end_iso = end_iso or now_iso()
    return conn.execute(
        """SELECT * FROM snapshots
           WHERE collected_at >= ? AND collected_at <= ?
           ORDER BY collected_at ASC, id ASC LIMIT ?""",
        (start_iso, end_iso, limit),
    ).fetchall()


# ---------------------------------------------------------------- AI 归因报告

def _ai_row_to_dict(row):
    """把库里的一行还原成前端可直接用的结构（JSON 列解析失败不炸）。"""
    if row is None:
        return None

    def _loads(text, fallback):
        try:
            val = json.loads(text or "")
        except (ValueError, TypeError):
            return fallback
        return val if isinstance(val, type(fallback)) else fallback

    return {
        "id": row["id"],
        "game_name": row["game_name"],
        "day": row["day"],
        "model": row["model"],
        "summary_md": row["summary_md"],
        "sources": _loads(row["sources_json"], []),
        "context": _loads(row["context_json"], {}),
        # 这一次归因的消耗（不含同日重新检索前那几次，那些在 ai_usage 里）
        "usage": {
            "prompt_tokens": int(row["prompt_tokens"] or 0),
            "cached_tokens": int(row["cached_tokens"] or 0),
            "completion_tokens": int(row["completion_tokens"] or 0),
            "total_tokens": int((row["prompt_tokens"] or 0) + (row["completion_tokens"] or 0)),
            "cost_cny": float(row["cost_cny"] or 0),
        },
        "created_at": row["created_at"],
    }


def get_ai_explanation(conn, game_name, day):
    """取某游戏某自然日的归因报告；没有返回 None。

    `day` 是自然日字符串（YYYY-MM-DD）。调用方必须显式给日期，避免「默认今天」
    这种隐式行为把时区问题藏起来。
    """
    row = conn.execute(
        "SELECT * FROM ai_explanations WHERE game_name=? AND day=?",
        (game_name, day),
    ).fetchone()
    return _ai_row_to_dict(row)


def list_ai_explained_games(conn, day, days=7):
    """某段时间内已有归因报告的游戏名集合 —— 列表页据此点亮「已分析」标记。

    只回游戏名，不回正文：雷达页一次要标几十行，整份报告没必要传。
    """
    rows = conn.execute(
        """SELECT DISTINCT game_name FROM ai_explanations
           WHERE day >= ? AND day <= ?""",
        ((_shift_day(day, -(days - 1))), day),
    ).fetchall()
    return {r["game_name"] for r in rows}


def _shift_day(day, delta_days):
    try:
        return (datetime.strptime(day, "%Y-%m-%d")
                + timedelta(days=delta_days)).strftime("%Y-%m-%d")
    except (TypeError, ValueError):
        return day


def save_ai_explanation(conn, game_name, day, model, summary_md,
                        sources=None, context=None, created_at=None, usage=None):
    """写入/覆盖当日归因报告，返回落库后的完整结构。

    用 UNIQUE(game_name, day) + UPSERT 实现「同日复用」：重新检索（force）
    会覆盖同一行，而不是堆出一串历史版本 —— 归因的结论应当与当天数据对应，
    留一堆过期版本只会让人分不清哪份是当前的。

    `usage` 是**这一次**调用的用量（会随覆盖一起更新）；跨次累计看 ai_usage
    流水表，别指望从这里求和。
    """
    created_at = created_at or now_iso()
    u = usage or {}
    payload = (
        model or "",
        summary_md or "",
        json.dumps(sources or [], ensure_ascii=False),
        json.dumps(context or {}, ensure_ascii=False),
        int(u.get("prompt_tokens") or 0),
        int(u.get("cached_tokens") or 0),
        int(u.get("completion_tokens") or 0),
        float(u.get("cost_cny") or 0),
        created_at,
    )
    conn.execute(
        """INSERT INTO ai_explanations
               (game_name, day, model, summary_md, sources_json, context_json,
                prompt_tokens, cached_tokens, completion_tokens, cost_cny, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(game_name, day) DO UPDATE SET
               model=excluded.model,
               summary_md=excluded.summary_md,
               sources_json=excluded.sources_json,
               context_json=excluded.context_json,
               prompt_tokens=excluded.prompt_tokens,
               cached_tokens=excluded.cached_tokens,
               completion_tokens=excluded.completion_tokens,
               cost_cny=excluded.cost_cny,
               created_at=excluded.created_at""",
        (game_name, day, *payload),
    )
    return get_ai_explanation(conn, game_name, day)


# ---------------------------------------------------------------- AI 用量流水

def save_ai_usage(conn, game_name, model, usage, day=None, created_at=None):
    """记一笔真实发生的调用消耗。一次调用一行，永不覆盖。

    失败的调用也要记（`ok=0`）：请求打到上游但被拒/超时，多数情况仍然消耗了
    token 或至少消耗了搜索次数，账要能对上。
    """
    u = usage or {}
    day = day or (created_at or now_iso())[:10]
    created_at = created_at or now_iso()
    cur = conn.execute(
        """INSERT INTO ai_usage
               (day, created_at, game_name, model, prompt_tokens, cached_tokens,
                completion_tokens, total_tokens, cost_cny, price_tier, ok)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (day, created_at, game_name or "", model or "",
         int(u.get("prompt_tokens") or 0),
         int(u.get("cached_tokens") or 0),
         int(u.get("completion_tokens") or 0),
         int(u.get("total_tokens") or 0),
         float(u.get("cost_cny") or 0),
         u.get("price_tier"),
         1 if u.get("ok", True) else 0),
    )
    return cur.lastrowid


def ai_usage_summary(conn, day=None):
    """累计用量汇总：总计 + 今日 + 按模型分。

    只做加法，不做估算 —— 没有流水的历史（计量上线前的调用）就是没有，
    不臆造一个数字填进去。
    """
    day = day or now_iso()[:10]

    def _agg(where="", params=()):
        row = conn.execute(
            f"""SELECT COUNT(*) AS calls,
                       COALESCE(SUM(prompt_tokens), 0)     AS prompt_tokens,
                       COALESCE(SUM(cached_tokens), 0)     AS cached_tokens,
                       COALESCE(SUM(completion_tokens), 0) AS completion_tokens,
                       COALESCE(SUM(total_tokens), 0)      AS total_tokens,
                       COALESCE(SUM(cost_cny), 0)          AS cost_cny
                FROM ai_usage {where}""",
            params,
        ).fetchone()
        return {
            "calls": int(row["calls"] or 0),
            "prompt_tokens": int(row["prompt_tokens"] or 0),
            "cached_tokens": int(row["cached_tokens"] or 0),
            "completion_tokens": int(row["completion_tokens"] or 0),
            "total_tokens": int(row["total_tokens"] or 0),
            "cost_cny": round(float(row["cost_cny"] or 0), 6),
        }

    by_model = [
        {"model": r["model"] or "(未记录)", **_agg("WHERE model = ?", (r["model"],))}
        for r in conn.execute(
            """SELECT model, COUNT(*) c FROM ai_usage
               GROUP BY model ORDER BY c DESC""").fetchall()
    ]
    return {
        "day": day,
        "total": _agg(),
        "today": _agg("WHERE day = ?", (day,)),
        "by_model": by_model,
    }


if __name__ == "__main__":
    path = init_db()
    with connect() as c:
        print(f"数据库就绪 → {path}")
        for name in ("snapshots", "game_metrics", "top_streamers",
                     "dark_horse_events", "ai_explanations"):
            n = c.execute(f"SELECT COUNT(*) c FROM {name}").fetchone()["c"]
            print(f"  {name:<18} {n} 行")