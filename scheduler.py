# -*- coding: utf-8 -*-
"""
game-heat-radar / scheduler.py
==============================
「什么时候采」从代码里搬出来，变成可配置项。

为什么要把调度独立成一个模块：
  * 采集时段直接决定跨天对比能不能成立 —— daily.py 的「同时段对齐」只有在
    两天采样时段有重叠时才判异动。若今天凌晨采、明天中午采，结论就是
    「时段无重叠，跳过判定」，等于白采。
  * 因此默认时刻刻意选在人气差异明显的几个档位（凌晨低峰 / 中午 / 傍晚 / 深夜），
    让每天的结构一致、又不必全天候高频采集。

两种模式：
  * daily    —— 每天固定时刻列表（推荐）。这是让「同时段对齐」生效的前提。
  * interval —— 每隔 N 小时采一次。适合想快速攒样本，但时段会逐日漂移。
"""

import json
import os
import threading
from datetime import datetime, timedelta

import db

SCHEDULE_PATH = os.path.join(db.DATA_DIR, "schedule.json")

# 默认时刻：凌晨低峰 + 中午 + 傍晚 + 夜间黄金档。
# 这四个点跨越了「没人看播」到「黄金档满载」的完整区间，中位数才代表当天常态。
DEFAULT_TIMES = ["02:00", "12:00", "18:00", "21:00"]

DEFAULTS = {
    "enabled": False,
    "mode": "daily",
    "times": DEFAULT_TIMES,
    "interval_hours": 6,
    "last_fired": None,      # 'YYYY-MM-DD HH:MM'
    "last_result": None,     # {'at':..., 'ok':bool, 'error':..., 'snapshot_id':...}
}

_lock = threading.Lock()


# ---------------------------------------------------------------- 读写配置

def _parse_times(raw):
    """把前端传来的时刻列表洗成合法 'HH:MM' 并排序去重。

    非法项丢弃而不报错（一个手滑的 '25:00' 不该让整份配置失效），
    但 '9:05' 这种没补零的合法输入要接受 —— 手工 curl 时很常见。
    """
    out = []
    for item in raw or []:
        text = str(item).strip()
        parts = text.split(":")
        if len(parts) != 2:
            continue
        try:
            hh, mm = int(parts[0]), int(parts[1])
        except ValueError:
            continue
        if not (0 <= hh <= 23 and 0 <= mm <= 59):
            continue
        norm = f"{hh:02d}:{mm:02d}"
        if norm not in out:
            out.append(norm)
    return sorted(out)


def load():
    """读配置；文件不存在或损坏时回落到默认值（绝不因配置坏了就起不来）。"""
    cfg = dict(DEFAULTS)
    cfg["times"] = list(DEFAULT_TIMES)
    if not os.path.exists(SCHEDULE_PATH):
        return cfg
    try:
        with open(SCHEDULE_PATH, encoding="utf-8") as fh:
            saved = json.load(fh)
    except (OSError, ValueError):
        return cfg
    if not isinstance(saved, dict):
        return cfg
    if isinstance(saved.get("enabled"), bool):
        cfg["enabled"] = saved["enabled"]
    if saved.get("mode") in ("daily", "interval"):
        cfg["mode"] = saved["mode"]
    times = _parse_times(saved.get("times"))
    if times:
        cfg["times"] = times
    try:
        hours = float(saved.get("interval_hours"))
        if 0.5 <= hours <= 168:
            cfg["interval_hours"] = hours
    except (TypeError, ValueError):
        pass
    for key in ("last_fired", "last_result"):
        if saved.get(key) is not None:
            cfg[key] = saved[key]
    return cfg


def save(cfg):
    """原子写：先写临时文件再 replace，避免容器重启时读到半截 JSON。"""
    os.makedirs(db.DATA_DIR, exist_ok=True)
    tmp = SCHEDULE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(cfg, fh, ensure_ascii=False, indent=1)
    os.replace(tmp, SCHEDULE_PATH)
    return cfg


def update(patch):
    """合并前端提交的字段，返回 (新配置, 被忽略的字段列表)。

    只接受白名单字段：前端多传一个字段不该悄悄改动行为。
    """
    with _lock:
        cfg = load()
        ignored = []
        if "enabled" in patch:
            cfg["enabled"] = bool(patch["enabled"])
        if "mode" in patch:
            mode = patch["mode"]
            if mode in ("daily", "interval"):
                cfg["mode"] = mode
            else:
                ignored.append("mode")
        if "times" in patch:
            times = _parse_times(patch["times"])
            if times:
                cfg["times"] = times
            else:
                ignored.append("times")   # 全非法 → 保留原值，不把配置清空
        if "interval_hours" in patch:
            try:
                hours = float(patch["interval_hours"])
                if 0.5 <= hours <= 168:
                    cfg["interval_hours"] = hours
                else:
                    ignored.append("interval_hours")
            except (TypeError, ValueError):
                ignored.append("interval_hours")
        save(cfg)
        return cfg, ignored


# ---------------------------------------------------------------- 下次执行时刻

def _today_at(now, hhmm):
    hh, mm = hhmm.split(":")
    return now.replace(hour=int(hh), minute=int(mm), second=0, microsecond=0)


def next_run(cfg, now=None):
    """算出下次该采的时间（本地时间）。未启用返回 None。

    时刻已过就顺延到明天 —— 这样即使服务重启，也不会追着一堆过期时刻连采。
    """
    if not cfg.get("enabled"):
        return None
    now = now or datetime.now()

    if cfg.get("mode") == "interval":
        last = cfg.get("last_fired")
        if not last:
            return now
        try:
            last_dt = datetime.strptime(last, "%Y-%m-%d %H:%M")
        except ValueError:
            return now
        return last_dt + timedelta(hours=float(cfg.get("interval_hours") or 6))

    times = cfg.get("times") or DEFAULT_TIMES
    for hhmm in times:
        candidate = _today_at(now, hhmm)
        if candidate > now:
            return candidate
    # 今天都过了 → 明天第一个时刻
    first = times[0]
    return _today_at(now, first) + timedelta(days=1)


def _slot_key(dt):
    """一分钟的粒度做去重键：同一分钟内重复触发只算一次。"""
    return dt.strftime("%Y-%m-%d %H:%M")


# 到点后允许多久之内还可以补触发。服务重启、容器重建都可能错过整点，
# 给 10 分钟窗口既不会漏采，也不会在下午启动时把上午的时刻全补一遍。
TRIGGER_GRACE_MINUTES = 10


def due(cfg, now=None):
    """现在是否该采了？返回该触发的时刻（'YYYY-MM-DD HH:MM'）或 None。

    **不能用 next_run 来判断到点**：next_run 的语义是「下一次」，到点那一刻
    它已经滚到下一个时刻，`now >= next_run` 永远不成立，定时采集会一次都不触发。
    正确做法是回头看「最近一个已到点的时刻」是否落在容差窗口内。
    """
    if not cfg.get("enabled"):
        return None
    now = now or datetime.now()

    if cfg.get("mode") == "interval":
        last = cfg.get("last_fired")
        if not last:
            return _slot_key(now)
        try:
            last_dt = datetime.strptime(last, "%Y-%m-%d %H:%M")
        except ValueError:
            return _slot_key(now)
        interval = timedelta(hours=float(cfg.get("interval_hours") or 6))
        return _slot_key(now) if now >= last_dt + interval else None

    times = cfg.get("times") or DEFAULT_TIMES
    candidates = [_today_at(now, t) for t in times]
    past = [c for c in candidates if c <= now]
    if past:
        slot = max(past)
    else:
        # 今天还没到第一个时刻。若现在是凌晨且昨天最后一档仍在容差内，
        # 仍应补这一次 —— 否则跨零点的重启会整天不采。
        slot = _today_at(now, times[-1]) - timedelta(days=1)
    if now - slot > timedelta(minutes=TRIGGER_GRACE_MINUTES):
        return None
    key = _slot_key(slot)
    if cfg.get("last_fired") == key:
        return None          # 这一档已经采过（落盘判断，重启后依然有效）
    return key


# ---------------------------------------------------------------- 调度线程

class Scheduler:
    """后台线程：每 tick 秒看一次是否到点，到点就调用 fire() 采集。

    fire 由 server 传入（触发那套带防重入锁的采集流程），本模块不直接
    import server/collector —— 否则循环依赖，且单测时很难替换。
    """

    def __init__(self, fire, tick_seconds=30):
        self.fire = fire
        self.tick = tick_seconds
        self._stop = threading.Event()
        self._thread = None
        self._fired_slot = None

    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="collect-scheduler",
                                        daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()

    def _run(self):
        while not self._stop.wait(self.tick):
            try:
                self.tick_once()
            except Exception:                      # noqa: BLE001
                # 调度线程绝不能因单次异常退出，否则「观察几天」会在中途静默断掉
                import traceback
                traceback.print_exc()

    def tick_once(self, now=None):
        """跑一次检查（单独抽出来，便于用假时间做验证）。"""
        cfg = load()
        slot = due(cfg, now)
        if not slot:
            return None
        if slot == self._fired_slot:
            return None          # 这个时刻已经触发过
        self._fired_slot = slot

        accepted = self.fire(trigger=f"schedule:{slot}")
        with _lock:
            cfg = load()
            cfg["last_fired"] = slot
            cfg["last_result"] = {
                "at": datetime.now().isoformat(timespec="seconds"),
                "ok": None if accepted is None else bool(accepted),
                "error": None if accepted else "已有一轮采集在进行，本次跳过",
            }
            save(cfg)
        return slot


def status():
    """给前端/接口用的完整状态。"""
    cfg = load()
    nxt = next_run(cfg)
    return {
        "config": cfg,
        "next_run": nxt.isoformat(timespec="seconds") if nxt else None,
        "next_run_display": nxt.strftime("%m-%d %H:%M") if nxt else None,
        "now": datetime.now().isoformat(timespec="seconds"),
    }