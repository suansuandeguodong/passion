# -*- coding: utf-8 -*-
"""
第一步验证：从已下载的 5m/15m 历史数据中，找出「快速下跌 / 快速上涨」段。

只识别「快速」这一段的动能腿（阶段1），不涉及后续的回暖/再拐头。
输出：币名, 周期, 方向, 开始时间, 结束时间（K线 openTime），供用户二次人工验证。

判定（EMA20 + ATR14，用 EMA 拐点切段）：
  快速下跌段（做空方向）需同时满足：
    - 段内 EMA 从局部高点单调/近似单调跌到局部低点
    - 累计位移 D = (E_end - E_start) / ATR  <= -0.6  （至少跌 0.6 ATR）
    - 平均速度 V = |D| / 段长度  >= 0.12          （每根至少 0.12 ATR）
    - 同向占比 down_ratio >= 0.7                 （至少 70% 根 EMA 是向下的）
    - 逆向根数 reverse_cnt <= 1
  快速上涨段（做多方向）完全镜像。

用法：
  python verify_fast_leg.py                # 默认跑全部已下载币，5m+15m
  python verify_fast_leg.py --interval 5m  # 只看 5m
  python verify_fast_leg.py --symbols BTCUSDT ETHUSDT
"""
import argparse
import csv
import os

# ── 参数（EMA20 / ATR14，与你之前框架一致）──
EMA_PERIOD = 20
ATR_PERIOD = 14
# 快速下跌阈值
FAST_MIN_DISPLACEMENT = 0.6    # 累计位移 >= 0.6 ATR
FAST_MIN_SPEED = 0.12          # 平均速度 >= 0.12 ATR/根
FAST_MIN_RATIO = 0.7           # 同向占比 >= 70%
FAST_MAX_REVERSE = 1           # 逆向根数 <= 1

DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data")


def load_csv(path):
    """读 CSV，返回 bars = [{t,o,h,l,c,v}, ...]（旧→新）。"""
    bars = []
    with open(path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            bars.append({
                "t": int(row["open_time"]),
                "o": float(row["open"]),
                "h": float(row["high"]),
                "l": float(row["low"]),
                "c": float(row["close"]),
                "v": float(row["volume"]),
            })
    return bars


def calc_ema(closes, period):
    """EMA 序列，前 period-1 位为 None。"""
    n = len(closes)
    out = [None] * n
    if n < period:
        return out
    alpha = 2.0 / (period + 1)
    ema = sum(closes[:period]) / period
    out[period - 1] = ema
    for i in range(period, n):
        ema = closes[i] * alpha + ema * (1 - alpha)
        out[i] = ema
    return out


def calc_atr(bars, period):
    """ATR 序列（Wilder），前 period 位为 None。"""
    n = len(bars)
    out = [None] * n
    if n <= period:
        return out
    # 初始 TR
    trs = []
    for i in range(1, n):
        h, l, pc = bars[i]["h"], bars[i]["l"], bars[i - 1]["c"]
        tr = max(h - l, abs(h - pc), abs(l - pc))
        trs.append(tr)
    if len(trs) < period:
        return out
    atr = sum(trs[:period]) / period
    out[period] = atr
    for i in range(period, len(trs)):
        atr = (atr * (period - 1) + trs[i]) / period
        out[i + 1] = atr
    return out


def find_fast_legs(bars, interval):
    """找快速下跌/上涨段。返回 [(方向, 起始idx, 结束idx, 起时间, 止时间), ...]"""
    closes = [b["c"] for b in bars]
    ema = calc_ema(closes, EMA_PERIOD)
    atr = calc_atr(bars, ATR_PERIOD)

    n = len(bars)
    results = []

    # 先把 EMA 的「拐点」找出来（比对相邻 EMA 的升降）
    # turn[i] = +1 表示这根从跌转涨（局部低点），-1 表示从涨转跌（局部高点）
    i = EMA_PERIOD  # 从有 EMA 的地方开始
    prev_dir = 0
    turns = []  # (idx, 'high'/'low')
    direction = None  # 当前 EMA 方向 'up'/'down'
    for i in range(EMA_PERIOD + 1, n):
        if ema[i] is None or ema[i - 1] is None:
            continue
        if ema[i] > ema[i - 1]:
            new_dir = 'up'
        elif ema[i] < ema[i - 1]:
            new_dir = 'down'
        else:
            new_dir = direction  # 走平保留原方向
        if direction is not None and new_dir is not None and new_dir != direction:
            if new_dir == 'up':
                turns.append((i - 1, 'low'))   # 前一根是局部低点
            else:
                turns.append((i - 1, 'high'))  # 前一根是局部高点
        direction = new_dir

    # 遍历每对相邻的「高点→低点」（下跌段）和「低点→高点」（上涨段）
    for k in range(len(turns) - 1):
        idx_a, kind_a = turns[k]
        idx_b, kind_b = turns[k + 1]

        # 下跌段：high -> low
        if kind_a == 'high' and kind_b == 'low':
            seg_start, seg_end = idx_a, idx_b
            if seg_end - seg_start < 2:
                continue
            # 段内每根 EMA 变化方向
            seg_len = seg_end - seg_start
            e_start = ema[seg_start]
            e_end = ema[seg_end]
            if e_start is None or e_end is None:
                continue
            ref_atr = atr[seg_end] if atr[seg_end] else atr[seg_start]
            if ref_atr is None or ref_atr <= 0:
                continue
            D = (e_end - e_start) / ref_atr
            V = abs(D) / seg_len
            # 同向占比：段内 EMA 向下根数
            down_cnt = 0
            rev_cnt = 0
            for j in range(seg_start + 1, seg_end + 1):
                if ema[j] < ema[j - 1]:
                    down_cnt += 1
                elif ema[j] > ema[j - 1]:
                    rev_cnt += 1
            ratio = down_cnt / seg_len
            if (D <= -FAST_MIN_DISPLACEMENT and V >= FAST_MIN_SPEED
                    and ratio >= FAST_MIN_RATIO and rev_cnt <= FAST_MAX_REVERSE):
                results.append(("SHORT", seg_start, seg_end,
                                bars[seg_start]["t"], bars[seg_end]["t"]))

        # 上涨段：low -> high
        elif kind_a == 'low' and kind_b == 'high':
            seg_start, seg_end = idx_a, idx_b
            if seg_end - seg_start < 2:
                continue
            seg_len = seg_end - seg_start
            e_start = ema[seg_start]
            e_end = ema[seg_end]
            if e_start is None or e_end is None:
                continue
            ref_atr = atr[seg_end] if atr[seg_end] else atr[seg_start]
            if ref_atr is None or ref_atr <= 0:
                continue
            D = (e_end - e_start) / ref_atr
            V = abs(D) / seg_len
            up_cnt = 0
            rev_cnt = 0
            for j in range(seg_start + 1, seg_end + 1):
                if ema[j] > ema[j - 1]:
                    up_cnt += 1
                elif ema[j] < ema[j - 1]:
                    rev_cnt += 1
            ratio = up_cnt / seg_len
            if (D >= FAST_MIN_DISPLACEMENT and V >= FAST_MIN_SPEED
                    and ratio >= FAST_MIN_RATIO and rev_cnt <= FAST_MAX_REVERSE):
                results.append(("LONG", seg_start, seg_end,
                                bars[seg_start]["t"], bars[seg_end]["t"]))

    return results


def fmt_ms(ms):
    import datetime
    return datetime.datetime.fromtimestamp(ms / 1000).strftime("%Y-%m-%d %H:%M")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", default=None, help="只看 5m 或 15m")
    ap.add_argument("--symbols", nargs="*", default=None)
    args = ap.parse_args()

    intervals = [args.interval] if args.interval else ["5m", "15m"]
    symbols = args.symbols

    print("=" * 70)
    print("快速下跌/上涨段识别结果（EMA20 + ATR14）")
    print(f"参数: 累计位移>=0.6ATR, 速度>=0.12ATR/根, 同向占比>=70%, 逆向<=1")
    print("=" * 70)

    total = 0
    for interval in intervals:
        d = os.path.join(DATA_DIR, interval)
        if not os.path.isdir(d):
            continue
        files = [f for f in sorted(os.listdir(d)) if f.endswith(".csv")]
        if symbols:
            files = [f for f in files if f.replace(".csv", "") in symbols]
        for f in files:
            sym = f.replace(".csv", "")
            bars = load_csv(os.path.join(d, f))
            legs = find_fast_legs(bars, interval)
            for direction, si, ei, ts, te in legs:
                total += 1
                print(f"{sym},{interval},{direction},{fmt_ms(ts)},{fmt_ms(te)}")

    print("=" * 70)
    print(f"共识别到 {total} 段快速下跌/上涨")
    print("（上面每行格式：币名,周期,方向,开始时间,结束时间）")


if __name__ == "__main__":
    main()
