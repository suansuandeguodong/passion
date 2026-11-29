# -*- coding: utf-8 -*-
"""
最终策略的权威统计脚本（唯一正本，已修正边界 bug 并统一口径）。

口径（明确定义，与用户最终确认一致）：
  - entry = 第1次拐头 ft1 收盘价
  - low1 = e..ft1 最低价
  - 跌破次数（拐头锚定）：跌破 low1 算第1次；之后等下一个拐头，才在拐头处结算 low2、
    记为"准备进入第2次"。"跌破 low1 后没等到拐头就直接破段低 L" => 仍只算第1次跌破。
  - 收复 entry = close > entry（结果落地前最早一次）
  - 结果 = 先摸段高 H（成功）/ 先破段低 L（失败）

输出五表：
  表1 命运五分类（纯事实口径，互斥穷尽，加总=总信号）
  表2 收复时点分布（拐头锚定跌破次数）
  表3 各次跌破后收复 -> 摸H命中率
  表4 low2 深度分布
  表5 止损①位置甜点（逐笔金额，移动加权成本无关，此处仅30%底仓单倍ATR）

只做多 5m/15m。disp>=3、pull<=6。
"""
import os, bisect, statistics
from collections import Counter
from verify_fast_leg import load_csv, calc_ema, calc_atr, EMA_PERIOD, ATR_PERIOD, find_fast_legs
DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'data')


def _find_turn(ema, start, end, n):
    """找 start..end 间第一个 EMA 由跌转涨拐头，带边界保护。"""
    end = min(end, n - 1)
    if start < 1:
        start = 1
    if start >= end + 1:
        return None
    prev = 'down'
    for i in range(start, end + 1):
        if ema[i - 1] is None:
            continue
        cur = ema[i]
        if cur is None:
            prev = 'down'
            continue
        ndd = 'up' if cur > ema[i - 1] else ('down' if cur < ema[i - 1] else prev)
        if prev == 'down' and ndd == 'up':
            return i
        prev = ndd
    return None


def analyze_long(bars, ema, A, ds, n):
    """对单个做多合格信号做完整分析，返回一个 dict（含表1~表5所需字段）。"""
    e, H, L = A['e'], A['H'], A['L']
    a0 = A['a']
    p = bisect.bisect_right(ds, e)
    bd = ds[p] if p < len(ds) else n
    ft = _find_turn(ema, e + 1, bd, n)
    if ft is None or ft - e > 6:
        return None
    entry = bars[ft]['c']
    low1 = min(bars[k]['l'] for k in range(e, ft + 1))

    # 结果
    res = None
    endi = n
    for i in range(ft + 1, n):
        if bars[i]['h'] >= H:
            res = 'H'; endi = i; break
        if bars[i]['l'] <= L:
            res = 'L'; endi = i; break
    if res is None:
        return None

    # 最早跌破 low1（纯事实）
    idx_broke1 = None
    for i in range(ft + 1, endi):
        if bars[i]['l'] < low1:
            idx_broke1 = i; break

    # 最早收复 entry（收盘 close>entry，且发生在跌破 low1 之后，含同根）
    idx_rec = None
    if idx_broke1 is not None:
        for i in range(idx_broke1, endi):
            if bars[i]['c'] > entry:
                idx_rec = i; break

    # 拐头锚定的"跌破次数" + low2 追踪 + 收复时第几次跌破
    # 状态机：ref=当前参考低点(初始low1)；broke_cnt=已结算的跌破次数；
    #         in_wait=是否已跌破待拐头；running=当前段最低
    ref = low1
    running = low1
    broke_cnt = 0
    in_wait = False
    low2 = None
    rec_turn_no = None  # 收复发生在第几次跌破之后（拐头锚定）

    def _ema_turn_up(i):
        return (i >= 2 and ema[i] is not None and ema[i - 1] is not None
                and ema[i - 2] is not None and ema[i - 1] <= ema[i - 2] and ema[i] > ema[i - 1])

    for i in range(ft + 1, endi):
        lo = bars[i]['l']
        c = bars[i]['c']
        if not in_wait:
            # 观察态：跌破 ref 才进入等拐头
            if lo < ref:
                in_wait = True
                running = ref
                broke_cnt += 1
        else:
            # 等拐头态：记录这段最低；拐头则结算
            if lo < running:
                running = lo
            if _ema_turn_up(i):
                # 结算这个低点
                ref = running
                if low2 is None:
                    low2 = running
                in_wait = False
                running = ref
        # 收复时点：记录当时 broke_cnt（若还没记录）
        if rec_turn_no is None and broke_cnt >= 1 and c > entry:
            rec_turn_no = broke_cnt

    # 若一直等拐头没结算 low2，但确实跌破过，用段内最低
    if low2 is None and idx_broke1 is not None:
        low2 = min(bars[k]['l'] for k in range(idx_broke1, endi))

    # 收复后是否再跌破 low1（测2用）：收复点之后到结果之间
    rebreak_low1 = False
    if idx_rec is not None:
        for i in range(idx_rec + 1, endi + 1):
            if bars[i]['l'] < low1:
                rebreak_low1 = True; break

    return {
        'res': res, 'entry': entry, 'low1': low1, 'a0': a0,
        'idx_broke1': idx_broke1, 'idx_rec': idx_rec,
        'low2': low2, 'low2_depth': (entry - low2) / a0 if low2 is not None else None,
        'rebreak_low1': rebreak_low1, 'endi': endi, 'H': H, 'L': L,
        'bars': bars, 'rec_turn_no': rec_turn_no,
    }


if __name__ == '__main__':
    files = sorted(f.replace('.csv', '') for f in os.listdir(os.path.join(DATA_DIR, '5m')) if f.endswith('.csv'))
    for interval in ['5m', '15m']:
        allrec = []
        n_files = 0
        for sym in files:
            try:
                bars = load_csv(os.path.join(DATA_DIR, interval, f'{sym}.csv'))
                ema = calc_ema([b['c'] for b in bars], EMA_PERIOD)
                atr = calc_atr(bars, ATR_PERIOD)
                n = len(bars)
                raw = find_fast_legs(bars, interval)
                segs = []
                for d, si, ei, ts, te in raw:
                    a = atr[ei] or atr[si] or 1
                    disp = abs(ema[ei] - ema[si]) / a
                    if d == 'LONG' and disp >= 3:
                        segs.append({'e': ei, 'a': a,
                                     'H': max(bars[x]['h'] for x in range(si, ei + 1)),
                                     'L': min(bars[x]['l'] for x in range(si, ei + 1))})
                ds = sorted(si for d, si, ei, ts, te in raw if d == 'DOWN')
                for A in segs:
                    r = analyze_long(bars, ema, A, ds, n)
                    if r:
                        allrec.append(r)
            except Exception:
                pass

        tot = len(allrec)
        print('===== %s 做多  总信号=%d =====' % (interval, tot))

        # 表1 命运六分类（互斥穷尽）
        A = sum(1 for r in allrec if r['idx_broke1'] is None and r['res'] == 'H')
        B = sum(1 for r in allrec if r['idx_broke1'] is not None and r['idx_rec'] is not None and r['res'] == 'H')
        C = sum(1 for r in allrec if r['idx_broke1'] is not None and r['idx_rec'] is not None and r['res'] == 'L')
        D = sum(1 for r in allrec if r['idx_broke1'] is not None and r['idx_rec'] is None and r['res'] == 'L')
        E = sum(1 for r in allrec if r['idx_broke1'] is not None and r['idx_rec'] is None and r['res'] == 'H')
        F = sum(1 for r in allrec if r['idx_broke1'] is None and r['res'] == 'L')  # 未跌破low1就破L(段低低于low1)
        print('【表1】A直上=%d(%.1f%%) B收复成功=%d(%.1f%%) C假收复=%d(%.1f%%) D不收复破位=%d(%.1f%%) E跌破不收复摸H=%d(%.1f%%) F未跌破low1破L=%d(%.1f%%)' % (
            A, A/tot*100, B, B/tot*100, C, C/tot*100, D, D/tot*100, E, E/tot*100, F, F/tot*100))
        print('       六类加总=%d (应=%d)' % (A+B+C+D+E+F, tot))

        # 表2 收复时点分布
        rec_no = [r['rec_turn_no'] for r in allrec if r['rec_turn_no'] is not None]
        c2 = Counter(rec_no)
        tot_rec = len(rec_no)
        print('【表2】收复时点(第几次跌破后)分布:')
        for k in sorted(c2):
            print('  第%d次跌破后收复 = %d (%.1f%%)' % (k, c2[k], c2[k]/tot_rec*100 if tot_rec else 0))

        # 表3 各次跌破后收复 -> 摸H命中率
        print('【表3】各次跌破后收复 -> 摸H占比:')
        for k in sorted(c2):
            sub = [r for r in allrec if r['rec_turn_no'] == k]
            h = sum(1 for r in sub if r['res'] == 'H')
            print('  第%d次后: n=%d 摸H=%d(%.1f%%) 破L=%d(%.1f%%)' % (
                k, len(sub), h, h/len(sub)*100, len(sub)-h, (len(sub)-h)/len(sub)*100))

        # 表4 low2 深度
        l2 = [r['low2_depth'] for r in allrec if r['low2_depth'] is not None]
        if l2:
            l2s = sorted(l2)
            print('【表4】low2深度(ATR): 样本=%d 中位=%.2f 平均=%.2f P25=%.2f P75=%.2f' % (
                len(l2), statistics.median(l2), statistics.mean(l2), l2s[len(l2s)//4], l2s[len(l2s)*3//4]))

        # 测2 收复后三命运
        rec = [r for r in allrec if r['idx_rec'] is not None]
        nrec = len(rec)
        if nrec:
            a2 = sum(1 for r in rec if r['rebreak_low1'] and r['res'] == 'H')
            b2 = sum(1 for r in rec if r['rebreak_low1'] and r['res'] == 'L')
            c2 = sum(1 for r in rec if not r['rebreak_low1'])
            print('【测2】收复后: 2a又破low1且摸H=%d(%.1f%%) 2b又破low1且破L=%d(%.1f%%) 2c未破low1摸H=%d(%.1f%%)' % (
                a2, a2/nrec*100, b2, b2/nrec*100, c2, c2/nrec*100))

        # 表5 止损①甜点：逐笔算 30%底仓在"收复后止损=low1-X"的真实盈亏
        print('【表5】止损①位置甜点(30%底仓单倍ATR期望)')
        for X in [0.0, 0.5, 1.0, 1.5, 2.0, 2.5, 3.0, 3.5]:
            pnls = []
            for r in rec:
                bars = r['bars']
                entry = r['entry']
                low1 = r['low1']
                a0 = r['a0']
                H = r['H']
                stop = low1 - X * a0
                endi = r['endi']
                rec_idx = r['idx_rec']
                # 逐根：从收复点之后，看先触 H 还是先触 stop
                for i in range(rec_idx + 1, endi + 1):
                    if bars[i]['h'] >= H:
                        pnls.append((H - entry) / a0)
                        break
                    if bars[i]['l'] <= stop:
                        pnls.append((stop - entry) / a0)
                        break
                else:
                    # 都没触发，落到结果
                    if bars[endi]['h'] >= H:
                        pnls.append((H - entry) / a0)
                    else:
                        pnls.append((bars[endi]['l'] - entry) / a0)
            if pnls:
                exp = statistics.mean(pnls)
                print('  止损 low1-%.1f ATR: 期望=%+.4f' % (X, exp))
        print()
