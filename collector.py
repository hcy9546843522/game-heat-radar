#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
game-heat-radar / collector.py
==============================
中国大陆游戏热度雷达 —— 第一阶段采集器（三源 + 归一化 + 综合热度分）

数据源（全部只读、免登录、免签名）：
  * 斗鱼   https://www.douyu.com/gapi/rkc/directory/mixList/0_0/{page}     (47 页 / ~5548 房间)
  * 虎牙   https://www.huya.com/cache.php?m=LiveList&do=getLiveListByPage   (65 页 / ~7760 房间)
           + https://www.huya.com/g_pc  单机热游 gid 白名单
  * B站    https://api.live.bilibili.com/room/v1/area/getRoomList           (网游/单机 各 15 页 x 80)

防风控策略（严格遵守）：
  * 全局串行，并发 1（不启用线程池）
  * 每次 HTTP 请求后强制随机休眠 300ms ~ 600ms
  * 常规桌面 Chrome UA；虎牙非 JSON 错误页等 1500ms 重试，最多 3 次

用法：
    python collector.py              # 采集 + 聚合 + 写出 data/*.json
    python collector.py --rebuild    # 复用 data/raw_*.json 重算（零外部请求）
    python collector.py --serve      # 采集后直接起 127.0.0.1:8765 静态服务
    python collector.py --serve-only # 不起采集，只起服务
"""

import json
import os
import random
import re
import sys
import time
import unicodedata
from datetime import datetime, timedelta, timezone

import requests

import daily
import db
from db import CATEGORY_CODE, PLATFORMS

# Windows 控制台中文输出
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
os.makedirs(DATA_DIR, exist_ok=True)

# ---------------------------------------------------------------- HTTP 基础

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
HEADERS = {
    "User-Agent": UA,
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
    "Connection": "keep-alive",
}

MIN_SLEEP, MAX_SLEEP = 0.30, 0.60     # 请求间强制随机休眠
TIMEOUT = 20
REQUEST_COUNT = 0
SESSION = requests.Session()
SESSION.headers.update(HEADERS)


def log(msg):
    print(msg, flush=True)


def polite_get(url, referer=None, timeout=TIMEOUT, attempts=3):
    """串行 GET：返回 Response 或 None；每次尝试后都休眠 300-600ms。

    **重试是必需的**：B站接口的偶发 ConnectTimeout 会让 collect_bili 当场 break，
    整轮静默丢掉一个平台（实测超时一次 = B站 0 房间、榜单退化成双平台）。
    因此连接层异常与 5xx 重试到 attempts 次；4xx 与 2xx 立刻返回 ——
    那属于内容问题，重试只是多打几次请求。
    """
    global REQUEST_COUNT
    headers = {"Referer": referer} if referer else None
    for attempt in range(1, attempts + 1):
        resp = None
        try:
            resp = SESSION.get(url, headers=headers, timeout=timeout)
        except Exception as exc:                  # noqa: BLE001
            log(f"    ! 请求异常 {type(exc).__name__}: {exc}")
        finally:
            REQUEST_COUNT += 1
            time.sleep(random.uniform(MIN_SLEEP, MAX_SLEEP))
        if resp is not None and resp.status_code < 500:
            return resp
        if attempt < attempts:
            log(f"    ! 第 {attempt}/{attempts} 次失败，2s 后重试")
            time.sleep(2.0)
    return None


# ---------------------------------------------------------------- 清洗工具

def norm_key(name):
    """名称归一化：NFKC + 小写 + 去标点空白，用于别名比对。"""
    s = unicodedata.normalize("NFKC", name or "").lower()
    s = re.sub(r"[\s\u3000·・:：,，。.、\-—_/\\|()（）\[\]【】'\"“”!！?？+&]+", "", s)
    return s


# 每个分区保留的头部直播间条数（用于 top_streamers 明细表）
TOP_STREAMERS_KEEP = 10


def top_rooms(podium, keep=TOP_STREAMERS_KEEP):
    """按人气降序取前 N 个直播间明细。"""
    ordered = sorted(podium, key=lambda x: x.get("ol") or 0, reverse=True)
    return ordered[:keep]


def top3_ratio_of(rooms):
    """前 3 名人气 / 总人气。"""
    total = sum(r.get("ol") or 0 for r in rooms)
    if not total:
        return 0.0
    top3 = sorted((r.get("ol") or 0 for r in rooms), reverse=True)[:3]
    return round(sum(top3) / total, 4)


# ---------------------------------------------------------------- 采集：斗鱼

DOUYU_CID1 = {1: "网游", 2: "娱乐", 8: "颜值", 9: "手游", 11: "知识",
              13: "正能量", 15: "单机", 20: "交友"}


def collect_douyu():
    log("[斗鱼] 拉取全站大盘 …")
    rooms = []
    page, total_pages = 1, 1
    while page <= total_pages and page <= 60:
        url = f"https://www.douyu.com/gapi/rkc/directory/mixList/0_0/{page}"
        resp = polite_get(url, referer="https://www.douyu.com/directory")
        if resp is None or resp.status_code != 200:
            log(f"    页 {page} 失败，跳过")
            page += 1
            continue
        try:
            payload = resp.json()
        except ValueError:
            log(f"    页 {page} 非 JSON，跳过")
            page += 1
            continue
        data = payload.get("data") or {}
        total_pages = int(data.get("pgcnt") or 0) or 1
        rows = data.get("rl") or []
        if not rows:
            break
        rooms.extend(rows)
        if page % 10 == 0 or page == total_pages:
            log(f"    页 {page}/{total_pages}  累计房间 {len(rooms)}")
        page += 1

    agg = {}
    for row in rooms:
        cid2 = row.get("cid2")
        name = (row.get("c2name") or "").strip()
        if cid2 is None or not name:
            continue
        key = str(cid2)
        slot = agg.setdefault(key, {
            "gid": key, "name": name, "cid1": row.get("cid1"),
            "rooms": 0, "ol": 0, "podium": [],
        })
        ol = int(row.get("ol") or 0)
        slot["rooms"] += 1
        slot["ol"] += ol
        rid = row.get("rid")
        url = (row.get("url") or "").strip()
        slot["podium"].append({
            "name": (row.get("nn") or "").strip() or "(匿名)",
            "ol": ol,
            "title": (row.get("rn") or "").strip(),
            "url": f"https://www.douyu.com{url}" if url.startswith("/") else (url or None),
            "room_id": str(rid) if rid is not None else None,
        })

    for slot in agg.values():
        slot["podium"] = top_rooms(slot["podium"])
        slot["category"] = DOUYU_CID1.get(slot["cid1"], "娱乐")

    log(f"[斗鱼] 完成：{len(rooms)} 个房间 / {len(agg)} 个分区")
    return {"platform": "douyu", "rooms_scanned": len(rooms), "games": list(agg.values())}


# ---------------------------------------------------------------- 采集：虎牙

def fetch_huya_whitelist(path, label):
    """虎牙分类页 → {gid: title}。用于单机 / 手游判定。

    只认 `li.g-gameCard-item` 游戏卡：页面侧栏 `recomend-item` 推荐位同样带
    data-gid/title（英雄联盟、王者荣耀、星秀、户外…），若一并收下会把网游
    和娱乐分区错标成单机。
    """
    log(f"[虎牙] 抓取 {path} {label}白名单 …")
    resp = polite_get(f"https://www.huya.com{path}", referer="https://www.huya.com/g")
    if resp is None or resp.status_code != 200:
        log(f"    ! {label}白名单抓取失败（HTTP），退化为名称匹配")
        return {}
    pairs = re.findall(
        r'<li class="g-gameCard-item"[^>]*data-gid="(\d+)"[^>]*title="([^"]*)"',
        resp.text,
    )
    if not pairs:                                  # 页面改版兜底
        pairs = re.findall(r'data-gid="(\d+)"[^>]*title="([^"]*)"', resp.text)
        log(f"    ! {label}游戏卡结构未匹配，回退通用规则（可能混入推荐位）")
    whitelist = {gid: title.strip() for gid, title in pairs if title.strip()}
    log(f"    {label} {len(whitelist)} 个 gid")
    return whitelist


def fetch_huya_whitelists():
    """/g_pc 单机热游 → 单机；/g_sy 手游休闲 → 手游。"""
    pc = fetch_huya_whitelist("/g_pc", "单机热游")
    sy = fetch_huya_whitelist("/g_sy", "手游休闲")
    return pc, sy


def huya_page(page, attempts=3):
    """单页拉取；非 JSON 错误页等 1500ms 重试。"""
    url = ("https://www.huya.com/cache.php?m=LiveList"
           f"&do=getLiveListByPage&tagAll=0&page={page}&pageSize=120")
    for attempt in range(1, attempts + 1):
        resp = polite_get(url, referer="https://www.huya.com/g/1")
        if resp is None:
            return None
        try:
            return resp.json()
        except ValueError:
            if attempt < attempts:
                log(f"    页 {page} 返回非 JSON（{len(resp.text)}B），1500ms 后重试 {attempt}/{attempts - 1}")
                time.sleep(1.5)
            else:
                log(f"    页 {page} 连续 3 次非 JSON，放弃该页")
    return None


# 明确的端游/竞技类：即使命中虎牙单机白名单也不得标记为单机。
# 虎牙 /g_pc 里混有「天天吃鸡」「永劫无间」「逃离塔科夫」等竞技端游条目。
FORCE_NETWORK = {
    norm_key(x) for x in (
        "绝地求生", "天天吃鸡", "吃鸡行动", "PUBG", "永劫无间", "逃离塔科夫",
        "永劫无间手游", "命运2", "罗布乐思", "方舟", "罗马复兴", "DOTA1",
        "魔兽争霸", "魔兽争霸3", "帝国时代", "帝国时代2", "帝国时代4",
        "红色警戒2", "全面战争", "骑马与砍杀", "骑马与砍杀系列",
        "Apex英雄", "彩虹六号", "界外狂潮", "猎杀：对决", "盗贼之海",
        "禁闭求生", "猛兽派对", "战锤40K：暗潮", "中国式网游", "边境",
        "星际争霸", "星际争霸2", "CS2", "CSGO", "穿越火线", "无畏契约",
        "坦克世界", "战争雷霆", "战舰世界", "使命召唤系列",
    )
}

# 白名单抓取失败时的名称兜底（仅在 gid/标题集合为空时生效）
PC_KEYS = {
    norm_key(x) for x in (
        "我的世界", "饥荒", "艾尔登法环", "黑神话：悟空", "只狼：影逝二度",
        "荒野大镖客2", "赛博朋克2077", "博德之门3", "星空", "幻兽帕鲁",
        "恐鬼症", "双人成行", "人类一败涂地", "星露谷物语", "泰拉瑞亚",
        "文明6", "求生之路2", "消逝的光芒2", "生化危机4重制版", "哈迪斯",
        "糖豆人：终极淘汰赛", "Among Us", "木筏求生", "绿色地狱",
    )
}
SY_KEYS = {
    norm_key(x) for x in (
        "王者荣耀", "和平精英", "金铲铲之战", "原神", "崩坏：星穹铁道",
        "明日方舟", "第五人格", "蛋仔派对", "欢乐斗地主", "三国杀",
        "英雄联盟手游", "QQ飞车手游", "暗区突围", "元梦之星", "鸣潮",
        "绝区零", "雀魂麻将", "阴阳师", "迷你世界", "狼人杀",
    )
}

def classify_category(gid, name, pc_gids, sy_gids, pc_keys=None, sy_keys=None):
    """返回 '单机' / '手游' / '网游'。

    优先级：强制端游 > 手游白名单 > 单机白名单 > 默认网游。
    单机必须由虎牙分类页的游戏卡命中，不做模糊猜测。
    """
    key = norm_key(name)
    if key in FORCE_NETWORK:
        return "网游"
    sy_keys = SY_KEYS if not sy_keys else sy_keys
    pc_keys = PC_KEYS if not pc_keys else pc_keys
    if (gid and gid in sy_gids) or key in sy_keys:
        return "手游"
    if (gid and gid in pc_gids) or key in pc_keys:
        return "单机"
    return "网游"


def collect_huya(pc_whitelist, sy_whitelist):
    log("[虎牙] 拉取全站大盘 …")
    rooms = []
    page, total_pages = 1, 1
    while page <= total_pages and page <= 80:
        payload = huya_page(page)
        if payload is None:
            page += 1
            continue
        data = payload.get("data") or {}
        total_pages = int(data.get("totalPage") or 0) or 1
        rows = data.get("datas") or []
        if not rows:
            break
        rooms.extend(rows)
        if page % 10 == 0 or page == total_pages:
            log(f"    页 {page}/{total_pages}  累计房间 {len(rooms)}")
        page += 1

    pc_gids = set(pc_whitelist)
    sy_gids = set(sy_whitelist)
    pc_titles = {norm_key(t) for t in pc_whitelist.values()}
    sy_titles = {norm_key(t) for t in sy_whitelist.values()}
    # 白名单为空（抓取失败）时才启用名称兜底
    pc_keys = set() if pc_gids or pc_titles else PC_KEYS
    sy_keys = set() if sy_gids or sy_titles else SY_KEYS

    agg = {}
    for row in rooms:
        name = (row.get("gameFullName") or "").strip()
        if not name:
            continue
        gid = str(row.get("gameHostName") or "").strip()
        slot = agg.setdefault(name, {
            "gid": gid, "name": name, "rooms": 0, "ol": 0, "podium": [],
            "category": classify_category(
                gid, name, pc_gids, sy_gids,
                pc_keys=pc_keys | pc_titles, sy_keys=sy_keys | sy_titles),
        })
        ol = int(row.get("totalCount") or 0)      # 行内 totalCount = 该房间观众人气
        slot["rooms"] += 1
        slot["ol"] += ol
        profile_room = str(row.get("profileRoom") or "").strip()
        slot["podium"].append({
            "name": (row.get("nick") or "").strip() or "(匿名)",
            "ol": ol,
            # roomName 常为空，直播间标题实际落在 introduction
            "title": ((row.get("roomName") or "").strip()
                      or (row.get("introduction") or "").strip()),
            "url": f"https://www.huya.com/{profile_room}" if profile_room else None,
            "room_id": profile_room or None,
        })

    for slot in agg.values():
        slot["podium"] = top_rooms(slot["podium"])
        slot.setdefault("category", "网游")

    log(f"[虎牙] 完成：{len(rooms)} 个房间 / {len(agg)} 个分区")
    return {"platform": "huya", "rooms_scanned": len(rooms), "games": list(agg.values())}


# ---------------------------------------------------------------- 采集：B站

# 三个父分区。**手游（parent=3）曾整类漏采**：B站 的王者荣耀 / 和平精英 /
# 金铲铲之战 等都在 3 下面，漏掉它会让人气凭空少 1647 万，并让这些游戏在
# 跨平台计分里白扔 30% 权重（B站缺席记 0）。三大类分区名互不重名（实测
# 交集为空），因此品类归属可以安全地由 parent 直接决定。
BILI_PARENTS = [(2, "网游"), (6, "单机"), (3, "手游")]

# 实测每个大类都有 39 页（3120 房间）。旧值 15 页只覆盖人气 93%，但房间数
# 只有四成——房间份额也进综合分，所以拉全量。留一页余量给分页抖动。
BILI_MAX_PAGES = 40


def collect_bili():
    log("[B站] 拉取网游 / 单机 / 手游 头部大盘 …")
    agg = {}
    rooms_scanned = 0
    for parent_id, category in BILI_PARENTS:
        got, page = 0, 1
        while page <= BILI_MAX_PAGES:
            url = ("https://api.live.bilibili.com/room/v1/area/getRoomList"
                   f"?platform=web&parent_area_id={parent_id}&area_id=0"
                   f"&page={page}&page_size=80&sort_type=online")
            resp = polite_get(url, referer=f"https://live.bilibili.com/{parent_id}")
            if resp is None or resp.status_code != 200:
                break
            try:
                payload = resp.json()
            except ValueError:
                break
            if payload.get("code") != 0:
                log(f"    parent={parent_id} 页 {page} code={payload.get('code')}，停止该大类")
                break
            rows = payload.get("data") or []
            if not rows:
                break
            for row in rows:
                area = (row.get("area_name") or "").strip()
                if not area:
                    continue
                slot = agg.setdefault(area, {
                    "gid": str(row.get("area_id") or ""), "name": area,
                    "rooms": 0, "ol": 0, "podium": [], "category": category,
                })
                ol = int(row.get("online") or 0)
                roomid = row.get("roomid")
                slot["rooms"] += 1
                slot["ol"] += ol
                slot["podium"].append({
                    "name": (row.get("uname") or "").strip() or "(匿名)",
                    "ol": ol,
                    "title": (row.get("title") or "").strip(),
                    "url": (f"https://live.bilibili.com/{roomid}" if roomid else None),
                    "room_id": str(roomid) if roomid else None,
                })
            got += len(rows)
            if len(rows) < 80:
                break
            page += 1
        rooms_scanned += got
        log(f"    parent={parent_id}({category}) 抓取 {got} 个房间")

    for slot in agg.values():
        # 保留 Top10 头部直播间明细（入库 top_streamers）
        slot["podium"] = top_rooms(slot["podium"])

    log(f"[B站] 完成：{rooms_scanned} 个房间 / {len(agg)} 个分区")
    return {"platform": "bili", "rooms_scanned": rooms_scanned, "games": list(agg.values())}


# ---------------------------------------------------------------- 清洗与归一化

# 别名 → 标准名。键会用 norm_key 归一化后比对。
ALIASES = {
    "无畏契约": ["无畏契约", "瓦罗兰特", "valorant", "瓦"],
    "无畏契约：源能行动": ["无畏契约源能行动", "valorantmobile"],
    "绝地求生": ["绝地求生", "pubg", "吃鸡", "绝地求生大逃杀", "天天吃鸡", "吃鸡行动"],
    "CS2": ["cs2", "csgo", "反恐精英2", "反恐精英", "counterstrike2"],
    "三角洲行动": ["三角洲行动", "三角洲", "deltaforce"],
    "英雄联盟": ["英雄联盟", "lol", "leagueoflegends"],
    "云顶之弈": ["云顶之弈", "lol云顶之弈", "tft", "teamfighttactics"],
    "DOTA2": ["dota2", "dota"],
    "王者荣耀": ["王者荣耀", "王者", "honorofkings"],
    "和平精英": ["和平精英", "gameforpeace"],
    "魔兽世界": ["魔兽世界", "wow", "worldofwarcraft"],
    "炉石传说": ["炉石传说", "hearthstone"],
    "穿越火线": ["穿越火线", "cf", "crossfire"],
    "暗区突围": ["暗区突围", "暗区突围无限", "arenabreakout"],
    "永恒之塔": ["永恒之塔", "aion"],
    "永恒之塔2": ["永恒之塔2", "aion2"],
    "黑神话：悟空": ["黑神话悟空", "黑神话", "blackmythwukong"],
    "赛博朋克2077": ["赛博朋克2077", "cyberpunk2077", "赛博朋克"],
    "GTA5": ["gta5", "侠盗猎车手5", "grandtheftauto5"],
    "GTA6": ["gta6", "侠盗猎车手6", "grandtheftauto6"],
    "GTA": ["gta", "侠盗猎车手", "grandtheftauto"],
    "影之刃零": ["影之刃零", "phantombladezero"],
    "影之刃": ["影之刃"],
    "我的世界": ["我的世界", "minecraft", "mc"],
    "永劫无间": ["永劫无间", "naraka", "narakabladepoint"],
    "逃离塔科夫": ["逃离塔科夫", "escapefromtarkov", "eft"],
    "艾尔登法环": ["艾尔登法环", "eldenring"],
    "艾尔登法环：黑夜君临": ["艾尔登法环黑夜君临", "eldenringnightreign"],
    "守望先锋": ["守望先锋", "overwatch", "ow"],
    "APEX英雄": ["apex", "apex英雄", "apexlegends"],
    "地下城与勇士": ["dnf", "地下城与勇士"],
    "剑网3": ["剑网3", "剑网三", "jx3"],
    "梦幻西游": ["梦幻西游"],
    "金铲铲之战": ["金铲铲之战", "金铲铲"],
    "原神": ["原神", "genshin", "genshinimpact"],
    "崩坏：星穹铁道": ["崩坏星穹铁道", "starrail", "崩坏"],
    "第五人格": ["第五人格", "identityv"],
    "使命召唤": ["使命召唤", "callofduty", "cod"],
    "绝区零": ["绝区零", "zenlesszonezero"],
    "鸣潮": ["鸣潮", "wutheringwaves"],
    "明日方舟": ["明日方舟", "arknights"],
    "星际争霸": ["星际争霸", "starcraft", "星际争霸2"],
    "魔兽争霸": ["魔兽争霸", "warcraft3", "魔兽争霸3"],
    "帝国时代": ["帝国时代", "ageofempires"],
    "三国杀": ["三国杀"],
    "欢乐麻将": ["欢乐麻将"],
    "斗地主": ["斗地主"],
    "四国军棋": ["四国军棋"],
    "坦克世界": ["坦克世界", "worldoftanks"],
    "战争雷霆": ["战争雷霆", "warthunder"],
    "战舰世界": ["战舰世界", "worldofwarships"],
    "激战2": ["激战2", "guildwars2"],
    "冒险岛": ["冒险岛", "maplestory"],
    "传奇": ["传奇", "热血传奇"],
    "传奇世界": ["传奇世界"],
    "QQ飞车": ["qq飞车", "qq飞车手游"],
    "QQ炫舞": ["qq炫舞"],
    "劲舞团": ["劲舞团"],
    "NBA2K": ["nba2k", "nba2kol", "nba2kol2", "nba2k27"],
    "FC ONLINE": ["fconline", "fifaonline"],
    "实况足球": ["实况足球", "pes", "efootball"],
    "糖豆人": ["糖豆人", "fallguys"],
    "恐鬼症": ["恐鬼症", "phasmophobia"],
    "致命公司": ["致命公司", "lethalcompany"],
    "幻兽帕鲁": ["幻兽帕鲁", "palworld"],
    "绝地潜兵2": ["绝地潜兵2", "helldivers2"],
    "博德之门3": ["博德之门3", "baldursgate3"],
    "荒野大镖客2": ["荒野大镖客2", "rdr2", "reddeadredemption2"],
    "战神": ["战神", "godofwar"],
    "只狼": ["只狼", "sekiro"],
    "仁王2": ["仁王2", "nioh2"],
    "卧龙：苍天陨落": ["卧龙苍天陨落", "woolong"],
    "星空": ["星空", "starfield"],
    "无人深空": ["无人深空", "nomanssky"],
    "霍格沃茨之遗": ["霍格沃茨之遗", "hogwartslegacy"],
    "巫师3": ["巫师3", "thewitcher3", "巫师3狂猎"],
    "怪物猎人": ["怪物猎人", "monsterhunter"],
    "方舟": ["方舟", "ark", "方舟生存进化"],
    "饥荒": ["饥荒", "dontstarve"],
    "泰拉瑞亚": ["泰拉瑞亚", "terraria"],
    "杀戮尖塔2": ["杀戮尖塔2", "slaythespire2"],
    "空洞骑士：丝之歌": ["空洞骑士丝之歌", "silksong"],
    "双影奇境": ["双影奇境", "splitfiction"],
    "光与影：33号远征队": ["光与影33号远征队", "expedition33"],
    "红色沙漠": ["红色沙漠", "crimsondesert"],
    "剑星": ["剑星", "stellarblade"],
    "无主之地4": ["无主之地4", "borderlands4"],
    "暗黑破坏神4": ["暗黑破坏神4", "diablo4", "暗黑4"],
    "逃离鸭科夫": ["逃离鸭科夫", "escapefromduckov"],
    "雀魂麻将": ["雀魂麻将", "雀魂"],
    "植物大战僵尸": ["植物大战僵尸", "pvz"],
    "帝国神话": ["帝国神话"],
    "马里奥制造": ["马里奥制造", "supermariomaker"],
    "英雄无敌": ["英雄无敌"],
    "罗布乐思": ["罗布乐思", "roblox"],
    "Among Us": ["amongus"],
    "Dread Hunger": ["dreadhunger"],
    "拳皇15": ["拳皇15", "kof15"],
    "燕云十六声": ["燕云十六声"],
    "无限暖暖": ["无限暖暖"],
    "明末：渊虚之羽": ["明末渊虚之羽", "wuchang"],
    "雾影猎人": ["雾影猎人"],
    "Subnautica 2：异星水域": ["subnautica2异星水域", "subnautica2"],
    "生化危机": ["生化危机", "residentevil"],
    "塞尔达传说：时之笛": ["塞尔达传说时之笛", "zelda"],
    "超级变色龙": ["超级变色龙"],
    "盛世天下": ["盛世天下"],
    "英勇之地": ["英勇之地"],
    "猛兽派对": ["猛兽派对", "partyanimals"],
    "碧蓝幻想Relink": ["碧蓝幻想relink", "granblue"],
    "全境封锁2": ["全境封锁2", "thedivision2"],
    "幻塔": ["幻塔", "toweroffantasy"],
    "堡垒之夜": ["堡垒之夜", "fortnite"],
    "彩虹六号": ["彩虹六号", "rainbowsix"],
    "雨中冒险2": ["雨中冒险2", "riskofrain2"],
    "以撒": ["以撒", "thebindingofisaac"],
    "风暴怕死队": ["风暴怕死队"],
    "深空当铺：可能是偷的": ["深空当铺可能是偷的"],
}

ALIAS_LOOKUP = {}
for _standard, _variants in ALIASES.items():
    for _v in _variants:
        ALIAS_LOOKUP[norm_key(_v)] = _standard

# 平台品类聚合桶（不是具体游戏，会污染榜单）
BUCKET_NAMES = {
    "热门游戏", "主机其他游戏", "其他单机", "主机游戏", "单机热游", "新游推荐",
    "独立游戏", "怀旧游戏", "恐怖游戏", "格斗游戏", "策略游戏", "体育游戏",
    "聚会游戏", "恋爱模拟游戏", "音乐游戏", "射击游戏", "小游戏", "互动剧游",
    "足球游戏", "军事游戏", "经典单机", "主机一起看", "经典怀旧", "其他",
    "手游其他", "网游其他", "卡牌潮玩", "二次元游戏", "新游", "热门",
    "综合", "其他游戏", "桌游", "沙盒游戏", "模拟游戏", "竞速游戏",
    "休闲游戏", "角色扮演", "冒险游戏", "动作游戏", "VR游戏", "网页游戏",
}

# 非游戏娱乐分区（精确名，避免误伤「二次元游戏」这类真游戏）
ENTERTAINMENT_NAMES = {
    "颜值", "星秀", "户外", "聊天", "二次元", "虚拟主播", "陪玩", "交友",
    "一起看", "互动点播", "原创", "体育", "美食", "音乐", "舞蹈", "电台",
    "生活", "购物", "知识", "数码科技", "人文社科", "纪录片", "成年教育",
    "正能量", "虎牙文化", "唱歌", "心动FM", "一起玩", "娱乐", "聊天室",
    "赛事", "电竞", "娱乐天地", "秀场", "手游休闲", "网络游戏", "单机游戏",
    "网游", "我的游戏日常", "Gal游戏综合区", "热门社区", "主机游戏区",
    "交友大厅", "语音", "交友派对", "户外探险", "美食探店", "生活服务",
    "舞蹈区", "音乐区", "唱见", "电台情感", "虚拟偶像", "国风", "古风",
    "游戏赛事", "电子竞技", "一起看电影", "一起看剧", "一起看动漫",
}
ENTERTAINMENT_KEYS = {norm_key(x) for x in ENTERTAINMENT_NAMES}
BUCKET_KEYS = {norm_key(x) for x in BUCKET_NAMES}


def canonical_name(raw):
    """返回 (标准名, 是否被剔除, 剔除原因)。"""
    key = norm_key(raw)
    if not key:
        return raw, True, "空名"
    # 「其他手游」「其他网游」「其他射击」这类平台兜底分区：同一份名单
    # 采集侧与读取侧必须一致，所以判定统一走 db.is_bucket_name。
    if db.is_bucket_name(raw):
        return raw, True, "品类聚合桶"
    if key in BUCKET_KEYS:
        return raw, True, "品类聚合桶"
    if key in ENTERTAINMENT_KEYS:
        return raw, True, "非游戏分区"
    return ALIAS_LOOKUP.get(key, raw.strip()), False, None


# ---------------------------------------------------------------- 合并与计分

PLATFORM_META = {
    "douyu": {"label": "斗鱼", "weight": 0.35, "color": "#ff6b35"},
    "huya": {"label": "虎牙", "weight": 0.35, "color": "#f5a623"},
    "bili": {"label": "B站", "weight": 0.30, "color": "#00a1d6"},
}


def build_platform_block(games, single_categories):
    """把单平台的分区列表 → 归一化后的 {标准名: 指标}，并返回该平台总盘。"""
    merged = {}
    total_rooms = total_ol = 0
    dropped = []
    for g in games:
        cat = g.get("category") or "网游"
        if cat not in ("网游", "手游", "单机"):
            dropped.append((g["name"], "非游戏大类"))
            continue
        name, skip, reason = canonical_name(g["name"])
        if skip:
            dropped.append((g["name"], reason))
            continue
        slot = merged.setdefault(name, {
            "rooms": 0, "ol": 0, "podium": [], "category": cat, "raw_names": set(),
        })
        slot["rooms"] += g["rooms"]
        slot["ol"] += g["ol"]
        slot["raw_names"].add(g["name"])
        slot["podium"].extend(g.get("podium") or [])
        # 大类归属：单机优先（跨类时以单机为准，便于冷门过滤）
        if cat == "单机":
            slot["category"] = "单机"
        total_rooms += g["rooms"]
        total_ol += g["ol"]

    for slot in merged.values():
        # 头部明细保留 Top10（top_streamers 用），top3 集中度仍按全部房间人气口径
        slot["podium"].sort(key=lambda x: x.get("ol") or 0, reverse=True)
        slot["podium"] = slot["podium"][:TOP_STREAMERS_KEEP]
        top3 = sum(p.get("ol") or 0 for p in slot["podium"][:3])
        slot["top3_ratio"] = round(top3 / slot["ol"], 4) if slot["ol"] > 0 else 0.0
        slot["share_ol"] = slot["ol"] / total_ol if total_ol else 0.0
        slot["share_rooms"] = slot["rooms"] / total_rooms if total_rooms else 0.0
        # 单平台得分（0-1）：人气份额 60% + 房间份额 40%
        slot["score"] = round(slot["share_ol"] * 0.6 + slot["share_rooms"] * 0.4, 8)
        slot["raw_names"] = sorted(slot["raw_names"])

    # 平台内排名。
    #
    # 这里**曾经**还算过一个 rel_score（平台内得分 / 平台内最高分），用于跨平台
    # 合成。但它和「1/平台内排名」叠加后，把名次差距放大成了断崖：第 1 名满分、
    # 第 2 名直接砍半、第 3 名只剩 1/3，于是第一 70 分、第三只有 21 分——那个
    # 落差完全是公式造出来的，不是热度真的差那么多。现已改用纯份额加权
    # （见 merge_cross_platform），rel_score 随之删除，platform_rank 保留给前端展示。
    ranked = sorted(merged.items(), key=lambda kv: kv[1]["score"], reverse=True)
    for idx, (_name, slot) in enumerate(ranked, 1):
        slot["platform_rank"] = idx

    return merged, {
        "rooms": total_rooms, "ol": total_ol,
        "games": len(merged), "dropped": dropped,
    }


def merge_cross_platform(blocks):
    """blocks: {platform: (merged_games, platform_totals)} → 跨平台游戏列表。

    计分口径 —— 两个指标都建立在「平台内份额」上：
      * heat_share      = Σ(平台权重 × 该平台内人气份额) × 100
      * composite_score = Σ(平台权重 × (人气份额×60% + 房间份额×40%)) × 100

    **为什么必须份额化**：斗鱼/虎牙/B站 的人气字段是各自的虚拟货币，不是同一个
    度量。实测同款游戏的每房间人气比值在 3.8x~27x 之间乱跳（英雄联盟 3.8x、
    CS2 19.4x、三角洲行动 27.2x）——如果只是平台规模差，这个比值应当稳定。
    比值乱跳说明绝对人气直接相加等于把三种货币当一种用：斗鱼+虎牙会占掉 96%，
    B站 无论真实热度如何都只剩 3%。份额化之后，三个平台的权重才真正生效。

    因为每个平台内的份额总和为 1，所以全体游戏的 composite_score 之和≈100，
    单个分数可以直接读作「占全网热度的百分比」。缺席平台记 0 —— 该游戏确实
    不在那个平台开播，不该拿补偿分。

    旧口径（已废弃）还乘了 rel_score（平台内得分/第一名得分）和 1/平台内排名，
    两者叠加把名次差放大成断崖：第 1 名满分、第 2 名砍半、第 3 名剩 1/3，
    于是出现「第一 70 分、第三 21 分」。那不是热度差，是公式造的。
    """
    universe = {}
    for platform, (merged, _totals) in blocks.items():
        for name, slot in merged.items():
            item = universe.setdefault(name, {
                "name": name, "platforms": {}, "total_rooms": 0, "total_ol": 0,
                "single_votes": 0, "mobile_votes": 0, "net_votes": 0,
            })
            item["platforms"][platform] = slot
            item["total_rooms"] += slot["rooms"]
            item["total_ol"] += slot["ol"]
            if slot["category"] == "单机":
                item["single_votes"] += 1
            elif slot["category"] == "手游":
                item["mobile_votes"] += 1
            else:
                item["net_votes"] += 1

    games = []
    for item in universe.values():
        composite = 0.0
        heat_share = 0.0
        weighted_top3 = 0.0
        for platform, slot in item["platforms"].items():
            w = PLATFORM_META[platform]["weight"]
            share_ol = slot.get("share_ol") or 0.0
            share_rooms = slot.get("share_rooms") or 0.0
            heat_share += w * share_ol
            composite += w * (share_ol * 0.6 + share_rooms * 0.4)
            weighted_top3 += slot["top3_ratio"] * slot["ol"]
        item["composite_score"] = round(composite * 100, 4)
        item["heat_share"] = round(heat_share * 100, 4)
        item["top3_ratio"] = (round(weighted_top3 / item["total_ol"], 4)
                              if item["total_ol"] else 0.0)
        item["platform_count"] = len(item["platforms"])
        # 品类投票：单机 / 手游 / 网游 各平台各一票，多数决。
        # 任一平台判为网游即视为网游（如三角洲行动在虎牙被归入手游休闲页，
        # 但斗鱼与 B 站均为网游），避免端游被错划到手游。
        item["is_single"] = item["single_votes"] > (
            item["mobile_votes"] + item["net_votes"])
        if item["is_single"]:
            item["category"] = "单机"
        elif item["mobile_votes"] > 0 and item["net_votes"] == 0:
            item["category"] = "手游"
        else:
            item["category"] = "网游"
        # 双端：官方同时提供 PC 与移动客户端。判定集中在 db.is_dual_end ——
        # 名单派生的静态属性，采集侧与读取侧必须用同一份实现，否则前端
        # 打出的标签和榜单里的口径会对不上。单机不参与双端。
        item["dual_end"] = (not item["is_single"]) and db.is_dual_end(item["name"])
        # 冷门单机过滤：单机需 总房间 >= 20 且 至少 2 个平台开播
        if item["is_single"]:
            item["filtered"] = not (item["total_rooms"] >= 20 and item["platform_count"] >= 2)
            item["filter_reason"] = (
                None if not item["filtered"] else
                f"总房间 {item['total_rooms']} < 20" if item["total_rooms"] < 20
                else f"仅 {item['platform_count']} 个平台开播"
            )
        else:
            item["filtered"] = False
            item["filter_reason"] = None
        games.append(item)

    games.sort(key=lambda x: x["composite_score"], reverse=True)
    top = games[0]["composite_score"] if games else 0
    for idx, item in enumerate(games, 1):
        item["rank"] = idx
        item["rank_score"] = round(item["composite_score"] / top * 100, 1) if top else 0.0
    return games


# ---------------------------------------------------------------- 主流程

def aggregate(douyu_raw, huya_raw, bili_raw):
    """三份平台原始聚合 → 清洗 / 归一化 / 计分（纯计算，不落盘）。"""
    log("[聚合] 清洗、别名归一化、跨平台计分 …")
    d_merged, d_tot = build_platform_block(douyu_raw["games"], {"单机"})
    h_merged, h_tot = build_platform_block(huya_raw["games"], {"单机"})
    b_merged, b_tot = build_platform_block(bili_raw["games"], {"单机"})
    blocks = {"douyu": (d_merged, d_tot), "huya": (h_merged, h_tot), "bili": (b_merged, b_tot)}

    for platform, (_m, tot) in blocks.items():
        log(f"    {PLATFORM_META[platform]['label']}: 房间 {tot['rooms']} / 人气 {tot['ol']:,} / "
            f"游戏 {tot['games']} / 剔除分区 {len(tot['dropped'])}")

    games = merge_cross_platform(blocks)
    filtered = [g for g in games if g["filtered"]]
    main_list = [g for g in games if not g["filtered"]]

    for idx, g in enumerate(main_list, 1):
        g["rank"] = idx
    for idx, g in enumerate(filtered, 1):
        g["filter_rank"] = idx
        g["rank"] = None          # 过滤游戏不进主榜，rank 留空
    return main_list, filtered, blocks


def metric_rows(main_list, filtered):
    """榜单对象 → game_metrics 行（含三平台分项与平台内排名）。"""
    rows = []
    for g in main_list + filtered:
        row = {
            "game_name": g["name"],
            "category": CATEGORY_CODE[g["category"]],
            "is_qualified": 0 if g["filtered"] else 1,
            "composite_score": g["composite_score"],
            "heat_share": g["heat_share"],
            "rank": g["rank"],
            "total_rooms": g["total_rooms"],
            "total_heat": g["total_ol"],
            "top3_ratio": g["top3_ratio"],
            "platform_count": g["platform_count"],
            "rank_delta": None,
            "score_growth_pct": None,
            # 品类投票：三个平台各自把这款游戏归进哪个分区，是采集到的事实。
            # 双端不落库 —— 它由 db.is_dual_end 按名单派生，读取时才计算。
            "single_votes": g.get("single_votes") or 0,
            "mobile_votes": g.get("mobile_votes") or 0,
            "net_votes": g.get("net_votes") or 0,
        }
        for p in PLATFORMS:
            slot = g["platforms"].get(p)
            row[f"{p}_rooms"] = slot["rooms"] if slot else 0
            row[f"{p}_heat"] = slot["ol"] if slot else 0
            row[f"{p}_rank"] = slot.get("platform_rank") if slot else None
        rows.append(row)
    return rows


def streamer_entries(main_list, filtered):
    """榜单对象 → top_streamers 行（每平台 Top10 直播间明细）。"""
    out = []
    for g in main_list + filtered:
        for platform in PLATFORMS:
            slot = g["platforms"].get(platform)
            if not slot:
                continue
            for pos, room in enumerate(slot.get("podium") or [], 1):
                out.append({
                    "game_name": g["name"],
                    "platform": platform,
                    "position": pos,
                    "streamer_name": room.get("name"),
                    "room_title": room.get("title"),
                    "room_heat": room.get("ol") or 0,
                    "room_url": room.get("url"),
                })
    return out


def pick_compare_snapshot(conn, collected_at):
    """选历史对比快照：优先 24 小时前同时段；历史不足则退到最早一轮。"""
    target = (datetime.fromisoformat(collected_at) - timedelta(hours=24)).isoformat(timespec="seconds")
    prev = db.snapshot_at_or_before(conn, target)
    if prev is None:
        prev = db.earliest_snapshot(conn)
    return prev


def annotate_history(rows, prev_map):
    """填充**轮级** rank_delta / score_growth_pct（详情页逐轮曲线的辅助标注）。

    真正的「黑马异动」不再在这里判定：一轮只有几分钟的瞬时切片，推荐位轮换、
    大主播上下播都会把分数拉出一倍落差，按轮打标得到的几乎全是噪声。
    异动统一交给 daily.recompute_day_events 按「天」判定。
    """
    if not prev_map:
        return
    for r in rows:
        p = prev_map.get(r["game_name"])
        prev_rank = p["rank"] if p else None
        prev_score = p["composite_score"] if p else None
        if prev_rank is not None and r["rank"] is not None:
            # 正数 = 排名上升（名次数字变小）
            r["rank_delta"] = prev_rank - r["rank"]
        if prev_score:
            r["score_growth_pct"] = round(
                (r["composite_score"] - prev_score) / prev_score * 100, 2)


def persist_snapshot(meta, main_list, filtered, source="collect"):
    """把一轮结果写进 radar.db，返回 (snapshot_id, 当天日级异动)。

    落库后立刻按「天」重算当天异动：当天第一次采集时这一天还没有基线，
    结果通常为空；同一天后续几轮都是在把当天样本补齐，事件随中位数收敛而更新。
    """
    db.init_db()
    collected_at = meta["collected_at"]
    rows = metric_rows(main_list, filtered)
    with db.connect() as conn:
        prev = pick_compare_snapshot(conn, collected_at)
        prev_map = db.metrics_map(conn, prev["id"]) if prev else {}
        annotate_history(rows, prev_map)
        sid = db.insert_snapshot(conn, meta, source=source)
        db.insert_game_metrics(conn, sid, rows)
        db.insert_top_streamers(conn, sid, streamer_entries(main_list, filtered))
        day = daily.day_key(meta.get("collected_at") or db.now_iso())
        events = daily.recompute_day_events(conn, day) or []
    log(f"[入库] snapshot #{sid}（上一轮基线 #{prev['id'] if prev else '-'}）："
        f"{len(rows)} 条游戏指标")
    log(f"[异动] {day} 日级重算：{len(events)} 条事件"
        + (f"（对比 {events[0]['baseline_day']}）"
           if events and events[0].get("baseline_day") else ""))
    return sid, events


def aggregate_and_write(douyu_raw, huya_raw, bili_raw, elapsed, requests_count,
                        collected_at=None, source="collect", write_json=True,
                        persist=True, update_meta=True):
    """三份平台原始聚合 → 清洗 / 归一化 / 计分 → 写 radar.db（可选写兼容 JSON）。"""
    main_list, filtered, blocks = aggregate(douyu_raw, huya_raw, bili_raw)
    games = main_list + filtered

    tz_cn = timezone(timedelta(hours=8))
    now = datetime.now(tz_cn)
    # 只有真实采集轮次才改写 collect_meta.json；--rebuild / 历史迁移一律只读，
    # 否则本地重算会把「请求数 / 耗时 / 采集时间」统计卡改成本次运行时间。
    collect_meta_path = os.path.join(DATA_DIR, "collect_meta.json")
    is_real_run = requests_count > 0
    if is_real_run and update_meta:
        collect_meta = {
            "collected_at": now.isoformat(timespec="seconds"),
            "collected_at_display": now.strftime("%Y-%m-%d %H:%M:%S (UTC+8)"),
            "duration_sec": round(elapsed, 1),
            "requests": requests_count,
        }
        with open(collect_meta_path, "w", encoding="utf-8") as fh:
            json.dump(collect_meta, fh, ensure_ascii=False, indent=1)
    else:
        try:
            with open(collect_meta_path, encoding="utf-8") as fh:
                collect_meta = json.load(fh)
        except (OSError, ValueError):
            collect_meta = {}

    stamp = collected_at or collect_meta.get("collected_at") or now.isoformat(timespec="seconds")
    try:
        display = datetime.fromisoformat(stamp).strftime("%Y-%m-%d %H:%M:%S (UTC+8)")
    except ValueError:
        display = collect_meta.get("collected_at_display") or now.strftime(
            "%Y-%m-%d %H:%M:%S (UTC+8)")
    meta = {
        "collected_at": stamp,
        "collected_at_display": display,
        "duration_sec": collect_meta.get("duration_sec", round(elapsed, 1)),
        "requests": collect_meta.get("requests", requests_count),
        "rebuilt_locally": not is_real_run,
        "total_rooms": sum(t["rooms"] for _m, t in blocks.values()),
        "total_games": len(games),
        "filtered_count": len(filtered),
        "main_count": len(main_list),
        "platforms": {
            p: {"label": PLATFORM_META[p]["label"], "weight": PLATFORM_META[p]["weight"],
                "rooms": blocks[p][1]["rooms"], "ol": blocks[p][1]["ol"],
                "games": blocks[p][1]["games"], "dropped": len(blocks[p][1]["dropped"])}
            for p in blocks
        },
        "excluded_samples": sorted({d[0] for _m, t in blocks.values() for d in t["dropped"]})[:40],
        "rules": {
            "sleep": "300-600ms/请求", "concurrency": 1,
            "score": "单平台=人气份额60%+房间份额40%；跨平台=平台内份额归一化×平台内排名倒数×平台权重",
            "filter": "单机：总房间>=20 且 覆盖>=2 平台，否则归入冷门单机",
        },
    }
    snapshot = {"meta": meta, "games": main_list, "filtered": filtered}

    if write_json:
        out_json = os.path.join(DATA_DIR, "latest_snapshot.json")
        with open(out_json, "w", encoding="utf-8") as fh:
            json.dump(snapshot, fh, ensure_ascii=False, indent=1)
        # file:// 兼容：同一份数据写成 window.__SNAPSHOT__
        with open(os.path.join(DATA_DIR, "snapshot.js"), "w", encoding="utf-8") as fh:
            fh.write("window.__SNAPSHOT__ = ")
            json.dump(snapshot, fh, ensure_ascii=False, separators=(",", ":"))
            fh.write(";\n")

    sid, events = persist_snapshot(meta, main_list, filtered, source=source) if persist else (None, [])

    log("-" * 68)
    log(f"房间 {meta['total_rooms']} / 游戏 {meta['total_games']} / "
        f"入榜 {meta['main_count']} / 过滤冷门单机 {meta['filtered_count']}")
    log(f"入库 → radar.db snapshot #{sid}")
    log("")
    log("Top 15（跨平台综合热度）：")
    for g in main_list[:15]:
        plats = "/".join(PLATFORM_META[p]["label"] for p in g["platforms"])
        log(f"  {g['rank']:>2}. {g['name']:<16} [{g['category']}] "
            f"分={g['composite_score']:>6.2f} 房间={g['total_rooms']:>4} "
            f"平台={plats}")
    if filtered:
        log("")
        log(f"已过滤冷门单机 {len(filtered)} 个（示例 5 个）：")
        for g in filtered[:5]:
            log(f"    · {g['name']}  房间={g['total_rooms']} 平台={g['platform_count']}  "
                f"原因={g['filter_reason']}")
    return snapshot


def rebuild_from_raw():
    """复用 data/raw_*.json 重新聚合（零外部请求），用于验证清洗与计分改动。"""
    log("=" * 68)
    log("游戏热度雷达 · 本地重建（复用 raw 快照，不发起任何网络请求）")
    log("=" * 68)
    raw = {}
    for platform in ("douyu", "huya", "bili"):
        path = os.path.join(DATA_DIR, f"raw_{platform}.json")
        with open(path, encoding="utf-8") as fh:
            raw[platform] = json.load(fh)
        log(f"  读入 raw_{platform}.json：{raw[platform]['rooms_scanned']} 个房间 / "
            f"{len(raw[platform]['games'])} 个分区")
    elapsed = 0.0
    # 首次重建时从旧快照播种 collect_meta.json，避免统计卡被清零
    collect_meta_path = os.path.join(DATA_DIR, "collect_meta.json")
    if not os.path.exists(collect_meta_path):
        try:
            with open(os.path.join(DATA_DIR, "latest_snapshot.json"), encoding="utf-8") as fh:
                prev_meta = json.load(fh)["meta"]
            seed = {k: prev_meta[k] for k in
                    ("collected_at", "collected_at_display", "duration_sec", "requests")
                    if k in prev_meta}
            if seed.get("requests"):
                with open(collect_meta_path, "w", encoding="utf-8") as fh:
                    json.dump(seed, fh, ensure_ascii=False, indent=1)
        except (OSError, ValueError, KeyError, TypeError):
            pass
    else:
        try:
            with open(collect_meta_path, encoding="utf-8") as fh:
                elapsed = float(json.load(fh).get("duration_sec") or 0.0)
        except (OSError, ValueError, TypeError):
            pass
    # 重建不发起请求 → requests_count=0，统计卡沿用 collect_meta.json 的真实值
    return aggregate_and_write(raw["douyu"], raw["huya"], raw["bili"], elapsed,
                               requests_count=0)


def legacy_raw_blocks(snap):
    """把旧版 JSON 快照还原成三平台 raw 结构，好让新的计分口径重算一遍。"""
    blocks = {p: {"platform": p, "rooms_scanned": 0, "games": []} for p in PLATFORMS}
    for g in (snap.get("games") or []) + (snap.get("filtered") or []):
        for platform, slot in (g.get("platforms") or {}).items():
            if platform not in blocks:
                continue
            blocks[platform]["games"].append({
                "gid": "", "name": g["name"],
                "rooms": int(slot.get("rooms") or 0),
                "ol": int(slot.get("ol") or 0),
                "podium": list(slot.get("podium") or []),
                "category": slot.get("category") or g.get("category") or "网游",
            })
    for p, block in blocks.items():
        block["rooms_scanned"] = sum(g["rooms"] for g in block["games"])
    return blocks


def seed_legacy_snapshot(force=False):
    """把 data/latest_snapshot.json 作为第一条历史记录导入 radar.db。

    只在库为空（或 force）时执行，避免重复导入同一轮数据。
    """
    path = os.path.join(DATA_DIR, "latest_snapshot.json")
    if not os.path.exists(path):
        log("[迁移] 未发现 latest_snapshot.json，跳过历史导入")
        return None
    db.init_db()
    with db.connect() as conn:
        if db.snapshot_count(conn) and not force:
            log("[迁移] radar.db 已有历史快照，跳过导入")
            return None
    try:
        with open(path, encoding="utf-8") as fh:
            snap = json.load(fh)
    except (OSError, ValueError) as exc:
        log(f"[迁移] 读取旧快照失败：{exc}")
        return None

    old_meta = snap.get("meta") or {}
    blocks = legacy_raw_blocks(snap)
    log("=" * 68)
    log(f"[迁移] 旧快照 {old_meta.get('collected_at')} → radar.db（作为首条历史）")
    log("=" * 68)
    return aggregate_and_write(
        blocks["douyu"], blocks["huya"], blocks["bili"],
        float(old_meta.get("duration_sec") or 0),
        int(old_meta.get("requests") or 0),
        collected_at=old_meta.get("collected_at"),
        source="legacy", write_json=False,
    )


def rebuild_from_raw():
    """复用 data/raw_*.json 重新聚合（零外部请求），用于验证清洗与计分改动。"""
    log("=" * 68)
    log("游戏热度雷达 · 本地重建（复用 raw 快照，不发起任何网络请求）")
    log("=" * 68)
    raw = {}
    for platform in ("douyu", "huya", "bili"):
        path = os.path.join(DATA_DIR, f"raw_{platform}.json")
        with open(path, encoding="utf-8") as fh:
            raw[platform] = json.load(fh)
        log(f"  读入 raw_{platform}.json：{raw[platform]['rooms_scanned']} 个房间 / "
            f"{len(raw[platform]['games'])} 个分区")
    elapsed = 0.0
    # 首次重建时从旧快照播种 collect_meta.json，避免统计卡被清零
    collect_meta_path = os.path.join(DATA_DIR, "collect_meta.json")
    if not os.path.exists(collect_meta_path):
        try:
            with open(os.path.join(DATA_DIR, "latest_snapshot.json"), encoding="utf-8") as fh:
                prev_meta = json.load(fh)["meta"]
            seed = {k: prev_meta[k] for k in
                    ("collected_at", "collected_at_display", "duration_sec", "requests")
                    if k in prev_meta}
            if seed.get("requests"):
                with open(collect_meta_path, "w", encoding="utf-8") as fh:
                    json.dump(seed, fh, ensure_ascii=False, indent=1)
        except (OSError, ValueError, KeyError, TypeError):
            pass
    else:
        try:
            with open(collect_meta_path, encoding="utf-8") as fh:
                elapsed = float(json.load(fh).get("duration_sec") or 0.0)
        except (OSError, ValueError, TypeError):
            pass
    # 重建不发起请求 → requests_count=0，统计卡沿用 collect_meta.json 的真实值
    return aggregate_and_write(raw["douyu"], raw["huya"], raw["bili"], elapsed,
                               requests_count=0, source="rebuild")


def run_collection():
    # 请求数是「本轮」的统计量，必须每轮从 0 开始。
    # 它原来只在模块加载时置 0、之后只增不减，容器长期不重启就会跨轮累加：
    # 线上实测 meta.requests 一路涨到 1589，而单轮真实请求只有 230-260 次。
    global REQUEST_COUNT
    REQUEST_COUNT = 0
    started = time.time()
    log("=" * 68)
    log("游戏热度雷达 · 三源采集（串行 / 300-600ms 间隔 / 单机白名单）")
    log("=" * 68)

    # 库为空时先把上一轮 JSON 快照迁移成历史基线，让本轮立刻有对比对象
    seed_legacy_snapshot()

    douyu_raw = collect_douyu()
    pc_whitelist, sy_whitelist = fetch_huya_whitelists()
    huya_raw = collect_huya(pc_whitelist, sy_whitelist)
    bili_raw = collect_bili()

    snapshot = aggregate_and_write(douyu_raw, huya_raw, bili_raw,
                                   time.time() - started, requests_count=REQUEST_COUNT)

    # 原始平台快照（聚合到分区粒度，保留别名以便复查）
    for platform, raw in (("douyu", douyu_raw), ("huya", huya_raw), ("bili", bili_raw)):
        path = os.path.join(DATA_DIR, f"raw_{platform}.json")
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(raw, fh, ensure_ascii=False, indent=1)
    with open(os.path.join(DATA_DIR, "huya_pc_whitelist.json"), "w", encoding="utf-8") as fh:
        json.dump(pc_whitelist, fh, ensure_ascii=False, indent=1)
    with open(os.path.join(DATA_DIR, "huya_sy_whitelist.json"), "w", encoding="utf-8") as fh:
        json.dump(sy_whitelist, fh, ensure_ascii=False, indent=1)

    log(f"采集完成：{snapshot['meta']['requests']} 次请求 / "
        f"{snapshot['meta']['duration_sec']}s")
    return snapshot


def serve(port=8765):
    import functools
    import http.server
    import socketserver

    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=BASE_DIR)
    socketserver.TCPServer.allow_reuse_address = True
    with socketserver.TCPServer(("127.0.0.1", port), handler) as httpd:
        log("")
        log(f"本地看板已启动 → http://127.0.0.1:{port}")
        log("  Ctrl+C 停止")
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            log("\n已停止。")


if __name__ == "__main__":
    args = set(sys.argv[1:])
    if "--serve-only" in args:
        serve()
    elif "--rebuild" in args:
        # 复用 raw 快照重算，零外部请求
        rebuild_from_raw()
        if "--serve" in args:
            serve()
    else:
        snap = run_collection()
        if "--serve" in args:
            serve()