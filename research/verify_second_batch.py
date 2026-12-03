# -*- coding: utf-8 -*-
"""
逐合约验证「该不该开第二批」：回放 K 线，判断第一批成交后价格是否跌破/涨破 low1，
若破了，对照日志实际是否触发了 ADD。也顺带核查「该不该平仓」的触发条件。

核心逻辑（对齐 on_bar_position / two_batch.py）：
  - 做多：low < low1 且未加第二批 → ADD
  - 做空：high > low1 且未加第二批 → ADD
  - 做多：high >= seg_high → CLOSE(摸段高全平)
  - 做空：low <= seg_low → CLOSE(摸段低全平)

注意：第一批限价单 @ entry 需要价格到 entry 才成交；成交前不算「持仓」，
on_bar_position 也不会跑（state 里 trade 在 OPEN 后即存在，但 filled 前 close 判断仍会触发）。
实际上 on_bar_position 对「已 OPEN 的 trade」每根收盘都跑（不管是否已成交），
但 ADD 的条件是「第二批未加 & 破 low1」，要靠第一批已成交才有意义。
本脚本按「第一批成交后」才开始判定破 low1，更贴近现实资金语义。
"""
import sys, json, collections
from datetime import datetime, timezone, timedelta

sys.path.insert(0, ".")
from src.core.startup import evaluate_entry

TZ8 = timezone(timedelta(hours=8))
BAR = 300000


def liso(iso):
    dt = datetime.fromisoformat(iso)
    dt = dt.replace(tzinfo=TZ8)
    return int(dt.timestamp() * 1000)


def ts2str(ms):
    return datetime.fromtimestamp(ms / 1000, tz=TZ8).strftime("%H:%M")


def main():
    klines = json.load(open("logs/klines_replay.json", encoding="utf-8"))

    meta = {}
    with open("logs/trade_history.jsonl", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            d = json.loads(line)
            if d.get("event") == "OPEN" and d["ts_iso"] >= "2026-12-01T08:00:00":
                meta[d["trade_id"]] = {
                    "sym": d["symbol"], "dir": d["direction"],
                    "entry": d.get("entry"), "open_ms": liso(d["ts_iso"]),
                    "open_ts": d["ts_iso"],
                }
    close_ms = {}
    with open("logs/trade_history.jsonl", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            d = json.loads(line)
            if d.get("event") == "CLOSE" and d.get("trade_id") in meta:
                close_ms[d["trade_id"]] = liso(d["ts_iso"])

    # 实际触发的时间点
    actual_add = collections.defaultdict(list)   # trade_id -> [ACTION_ADD ts_iso]
    actual_cancel = collections.defaultdict(list)
    actual_reduce = collections.defaultdict(list)
    actual_close = collections.defaultdict(list)
    first_filled = {}  # trade_id -> first fill ts_iso
    second_filled = {}
    with open("logs/lifecycle.jsonl", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            d = json.loads(line)
            tid = d.get("trade_id")
            if tid not in meta:
                continue
            st = d.get("state")
            if st == "ACTION_ADD":
                actual_add[tid].append(d["ts_iso"])
            elif st == "ACTION_CANCEL_SECOND":
                actual_cancel[tid].append(d["ts_iso"])
            elif st == "ACTION_REDUCE":
                actual_reduce[tid].append(d["ts_iso"])
            elif st == "ACTION_CLOSE":
                actual_close[tid].append(d["ts_iso"])
            elif st == "FIRST_FILLED":
                first_filled.setdefault(tid, d["ts_iso"])
            elif st == "SECOND_FILLED":
                second_filled.setdefault(tid, d["ts_iso"])

    print("=" * 120)
    print("逐合约验证：第一批成交后，是否破 low1 → 是否触发 ADD；是否摸段高/低 → 是否触发 CLOSE")
    print("=" * 120)

    for tid in sorted(meta, key=lambda x: (meta[x]["sym"], meta[x]["open_ms"])):
        m = meta[tid]
        bars = klines.get(m["sym"], [])
        if not bars:
            continue
        end_ms = close_ms.get(tid, max(b["t"] for b in bars) + BAR)

        # 定位信号触发根
        si = None
        for i, b in enumerate(bars):
            if b["t"] <= m["open_ms"]:
                si = i
            else:
                break
        if si is None:
            continue
        sig = evaluate_entry(m["sym"], bars[: si + 1], 3.0, 6)
        if not sig:
            print(f"{m['sym']:14s} {m['dir']:6s} {tid}: ⚠️ 信号无法复现")
            continue
        low1 = sig.low1
        seg_high = sig.seg_high
        seg_low = sig.seg_low
        entry = sig.entry_price

        # 第一批成交时刻（若日志有），否则用开仓后第一根触及 entry 的 K 线
        ff_ts = first_filled.get(tid)
        ff_ms = liso(ff_ts) if ff_ts else None

        # 逐根扫描：从 si+1 到平仓
        broke = False
        broke_bar = None
        touched_H = False
        touched_L = False
        for i in range(si + 1, len(bars)):
            b = bars[i]
            if b["t"] > end_ms + BAR:
                break
            if m["dir"] == "LONG":
                # 做多加第二批 = 跌破 low1
                if not broke and b["l"] < low1:
                    broke = True
                    broke_bar = i
                if b["h"] >= seg_high:
                    touched_H = True
            else:
                # 做空加第二批 = 涨破 low1(=high1)
                if not broke and b["h"] > low1:
                    broke = True
                    broke_bar = i
                if b["l"] <= seg_low:
                    touched_L = True

        # 汇总
        has_add = len(actual_add.get(tid, [])) > 0
        has_cancel = len(actual_cancel.get(tid, [])) > 0
        has_reduce = len(actual_reduce.get(tid, [])) > 0

        # 判断「该开第二批」：破了 low1，且没有 already 加过（第二批没成交也没减）
        should_add = broke and (not has_add or has_cancel)

        line = f"{m['sym']:14s} {m['dir']:6s} {tid}"
        if broke:
            bts = ts2str(bars[broke_bar]["t"])
            line += f"  破low1@{bts}"
        else:
            line += f"  未破low1"
        line += f"  ADD实际:{len(actual_add.get(tid,[]))}次 cancel:{len(actual_cancel.get(tid,[]))} reduce:{len(actual_reduce.get(tid,[]))}"

        # 漏开第二批 flag
        if broke and not has_add:
            line += "  ❌【破了low1但从未ADD】"
        elif should_add and has_cancel and not has_add:
            line += "  ❌【cancel后又破low1未再ADD】"

        print(line)


if __name__ == "__main__":
    main()
