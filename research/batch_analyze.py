# -*- coding: utf-8 -*-
"""
批量分析第 11~24 个合约的完整生命周期，对照真实 K 线，判定每个状态。

输出结构（每个 trade_id 一份 JSON，也打印摘要）：
  - 信号：entry/low1/H/L/force70 + 排队时长
  - 逐状态：生命周期去重序列
  - 止损数量轨迹（检测崩缩 = BUG-3）
  - 关键价对照：破 low1/high1、摸段高/低、收复 entry 的 K 线
  - 判定清单
"""
import json, sys, collections
from datetime import datetime, timezone, timedelta

sys.path.insert(0, ".")
TZ8 = timezone(timedelta(hours=8))

TARGETS = [
    ("ENAUSDT", "a7a5754a"), ("SUIUSDT", "049b9cdc"), ("UNIUSDT", "395ac699"),
    ("OUSDT", "fc9a6c09"), ("WLDUSDT", "442c32fa"), ("1000SHIBUSDT", "44257e91"),
    ("VANAUSDT", "58666c3b"), ("MANTRAUSDT", "948e4e92"), ("ELSAUSDT", "c52de7d0"),
    ("EULUSDT", "bb39dfd3"), ("IDOLUSDT", "f33d92ec"), ("ZECUSDT", "92200480"),
    ("TRUMPUSDT", "cd0aa3f0"), ("NEARUSDT", "34d708ac"),
]

def liso(iso):
    dt = datetime.fromisoformat(iso)
    dt = dt.replace(tzinfo=TZ8)
    return int(dt.timestamp() * 1000)

def ts2str(ms):
    return datetime.fromtimestamp(ms / 1000, tz=TZ8).strftime("%H:%M")

def load_lifecycle(tid):
    steps = []
    with open("logs/lifecycle.jsonl", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            d = json.loads(line)
            if d.get("trade_id") == tid:
                steps.append(d)
    # 去重连续 (state, event)
    dedup = []
    prev = None
    for s in steps:
        key = (s["state"], s.get("event"))
        if key != prev:
            dedup.append(s)
            prev = key
    return dedup

def load_th(tid):
    rows = []
    with open("logs/trade_history.jsonl", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            d = json.loads(line)
            if d.get("trade_id") == tid:
                rows.append(d)
    return rows

def load_signal(sym):
    sigs = []
    with open("logs/lifecycle.jsonl", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            d = json.loads(line)
            if d.get("symbol") == sym and d.get("state") == "SIGNAL" and d.get("event") == "identified":
                p = d.get("params", {})
                sigs.append({
                    "ts": d["ts_iso"], "dir": d.get("direction"),
                    "entry": p.get("entry"), "low1": p.get("low1"),
                    "force70": p.get("force_seventy"),
                })
    return sigs

def main():
    klines = json.load(open("logs/klines_replay.json", encoding="utf-8"))
    out = {}
    for sym, tid in TARGETS:
        steps = load_lifecycle(tid)
        th = load_th(tid)
        sigs = load_signal(sym)
        bars = klines.get(sym, [])

        # 基本元数据
        open_d = next((d for d in th if d["event"] == "OPEN"), None)
        close_d = next((d for d in th if d["event"] == "CLOSE"), None)
        fills = [d for d in th if d["event"] == "FILL"]
        adds = [d for d in th if d["event"] == "ADD"]
        cancels = [d for d in th if d["event"] == "CANCEL"]

        # 止损轨迹
        stop_traj = [(d["ts_iso"][11:19], d.get("stop"), d.get("qty"), d.get("reason"))
                     for d in th if d.get("event") == "SET_STOP"]

        # 止损崩缩判定：数量从大值崩到接近 0（或 stop 价格异常）
        min_qty = None
        max_qty = None
        for d in th:
            if d.get("event") == "SET_STOP" and d.get("qty") is not None:
                q = float(d["qty"])
                min_qty = q if min_qty is None else min(min_qty, q)
                max_qty = q if max_qty is None else max(max_qty, q)

        # 关键价
        first = next((d for d in steps if d["state"] == "FIRST_WAITING"), None)
        p = first["params"] if first else {}
        entry = p.get("entry")
        low1 = p.get("low1")
        seg_high = p.get("seg_high")
        seg_low = p.get("seg_low")
        stop0 = p.get("stop")
        direction = open_d["direction"] if open_d else "?"
        force70 = p.get("force_seventy")

        # 排队时长
        sig_ts = sigs[0]["ts"] if sigs else None
        open_ts = open_d["ts_iso"] if open_d else None
        queue_min = None
        if sig_ts and open_ts:
            queue_min = round((liso(open_ts) - liso(sig_ts)) / 60000, 1)

        # 逐状态摘要
        state_seq = [(d["ts_iso"][11:19], d["state"], d.get("event")) for d in steps]

        # 关键动作
        actions = [d for d in steps if d["state"].startswith("ACTION")]

        # 判断清单
        flags = []
        # 崩缩检测
        if max_qty is not None and min_qty is not None and max_qty > 0 and (min_qty / max_qty) < 0.1 and min_qty < 1:
            flags.append(f"⚠️止损崩缩 qty {max_qty:.2f}→{min_qty:.4f}")
        # ghost 空手
        if any(d["state"] == "CLOSED" and d.get("event") == "ghost_cleanup" for d in steps):
            flags.append("⚠️ghost空手离场")
        # 止盈单 EXPIRED
        if any(d["state"] in ("TP_RECOVER", "TP2_RECOVER") for d in steps):
            flags.append("⚠️止盈单EXPIRED重挂")
        # 是否有第二批
        has_add = len(adds) > 0
        # recover reason
        recover_stops = [d for d in th if d.get("event") == "SET_STOP" and d.get("reason") == "recover"]

        out[tid] = {
            "sym": sym, "dir": direction, "entry": entry,
            "low1": low1, "seg_high": seg_high, "seg_low": seg_low,
            "stop0": stop0, "force70": force70,
            "sig_ts": sig_ts, "open_ts": open_ts, "queue_min": queue_min,
            "state_seq": state_seq,
            "stop_traj": stop_traj,
            "min_qty": min_qty, "max_qty": max_qty,
            "fills": [(d.get("batch"), d.get("total_qty")) for d in fills],
            "adds": [(d["ts_iso"][11:19], d.get("qty"), d.get("price")) for d in adds],
            "cancels": [(d["ts_iso"][11:19], d.get("reason")) for d in cancels],
            "pnl": close_d.get("pnl") if close_d else None,
            "close_reason": close_d.get("reason") if close_d else None,
            "flags": flags,
        }

        # 打印摘要
        print(f"\n{'='*100}")
        print(f"{sym:14s} {direction:5s} {tid}  entry={entry} low1={low1} force70={force70}")
        print(f"  信号{tid} sig={sig_ts} 开仓={open_ts} 排队={queue_min}分")
        print(f"  生命周期: {' -> '.join(f'{t} {s}' for t,s,e in state_seq)}")
        if stop_traj:
            print(f"  止损轨迹: " + " ; ".join(f"{t} {st}(qty={q})" for t,st,q,r in stop_traj))
        print(f"  第二批: {'有' if has_add else '无'}  平仓: {close_d.get('reason') if close_d else '?'} pnl={close_d.get('pnl') if close_d else '?'}")
        for fl in flags:
            print(f"  {fl}")

    json.dump(out, open("logs/batch_analysis_11_24.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(f"\n\n落盘 logs/batch_analysis_11_24.json，共 {len(out)} 个合约")

if __name__ == "__main__":
    main()
