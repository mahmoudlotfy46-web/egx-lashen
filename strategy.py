#!/usr/bin/env python3
"""الاستراتيجية الأسبوعية بتنفيذ أعمى.
python strategy.py data.csv   (date,ticker,open,high,low,close,volume) أو index.html
"""
import os, sys, csv, json, math, random, datetime as dt

CFG = dict(start='2025-01-01', cap=100000, liq=400000, th=.04, tol=.005, fee=0.0, gap=.10, cancel=True, divtax=0.0)

def load(path):
    """يرجع dates و {ticker: {day_index: (o,h,l,c,v)}}"""
    if path.endswith('.csv'):
        R = list(csv.DictReader(open(path, encoding='utf-8-sig')))
        dates = sorted({r['date'][:10] for r in R}); di = {d: i for i, d in enumerate(dates)}
        S = {}
        for r in R:
            S.setdefault(r['ticker'], {})[di[r['date'][:10]]] = tuple(float(r[k] or 0) for k in ('open','high','low','close','volume'))
        return dates, S
    L = open(path, encoding='utf-8').read().split('\n')
    get = lambda p: json.loads(next(x for x in L if x.startswith(p))[len(p):].rstrip(';'))
    D, O = get('let DATA='), get('const OHL=')
    S = {}
    for t, gaps, p, v in D['stocks']:
        k, q, S[t] = -1, O.get(t), {}
        for n, g in enumerate(gaps):
            k += g
            S[t][k] = (*(q[3*n:3*n+3] if q else (0, 0, 0)), p[n], v[n])
    dates = D['dates']
    U = os.path.join(os.path.dirname(os.path.abspath(path)), 'data', 'updates.json')
    if os.path.exists(U):                       # الجلسات اللي اتحملت بعد بيانات الصفحة
        St = json.load(open(U, encoding='utf-8'))
        dates = dates + sorted({d for b in St['bars'].values() for d in b if d > dates[-1]})
        di = {d: i for i, d in enumerate(dates)}
        for t, b in S.items():
            f = St['adj'].get(t, 1)
            for k, (o, h, l, c, v) in list(b.items()):
                b[k] = (o*f, h*f, l*f, c*f, v)
            for d, x in St['bars'].get(t, {}).items():
                if d in di: b[di[d]] = tuple(x)
    return dates, S

def load_actions(path):
    """actions.csv: ticker,ex_date,kind,value
    kind: cash (جنيه للسهم) | bonus (أسهم مجانية لكل سهم) | split (عدد الأسهم بعد لكل سهم) | none (حركة سوق) | rights
    value فاضية أو kind فاضي أو rights = السهم يتستبعد لحد ما يتراجع."""
    try:
        return list(csv.DictReader(open(path, encoding='utf-8-sig')))
    except FileNotFoundError:
        return []

def apply_actions(dates, S, actions, tax=0.0):
    S = {t: dict(b) for t, b in S.items()}; divs, out, log = {}, set(), []
    for a in sorted(actions, key=lambda a: a['ex_date']):
        t, kind = a['ticker'].strip().upper(), a['kind'].strip().lower()
        if t not in S or kind == 'none': continue
        d = next((i for i, x in enumerate(dates) if x >= a['ex_date'] and i in S[t]), None)
        if kind not in ('cash', 'bonus', 'split') or not a['value'].strip():
            out.add(t); continue
        if d is None: continue
        v = float(a['value'])
        if kind == 'cash':
            divs.setdefault(t, {})[d] = v*(1-tax); continue
        m = 1+v if kind == 'bonus' else v
        before = [i for i in S[t] if i < d]
        if not before: continue
        jump = S[t][d][3] / S[t][max(before)][3]
        if abs(jump*m - 1) < abs(jump - 1):       # السعر لسه مش معدل
            for i in before:
                o, h, l, c, vol = S[t][i]; S[t][i] = (o/m, h/m, l/m, c/m, vol*m)
            log.append((t, a['ex_date'], 'اتعدل'))
        else:
            log.append((t, a['ex_date'], 'السعر معدل أصلاً أو النسبة غلط: راجعه'))
    for t in out: S.pop(t)
    return S, divs, sorted(out), log

def blind(S, seed=None):
    """أسماء مخفية وأسعار مضروبة في معامل سري. قيمة التداول والنسب ثابتة."""
    rnd = random.Random(seed); names = list(S); rnd.shuffle(names)
    B, key = {}, {}
    for i, t in enumerate(names):
        f = 2.0 ** rnd.randint(-3, 3); code = f'X{i:03d}'; key[code] = (t, f)
        B[code] = {d: (o*f, h*f, l*f, c*f, v/f) for d, (o, h, l, c, v) in S[t].items()}
    return B, key

def run(S, weeks, cfg, divs={}):
    """weeks[d] = رقم الأسبوع. المحرك لا يرى أسماء ولا تواريخ، ولا أي يوم بعد d."""
    idx = {t: sorted(b) for t, b in S.items()}
    pos = {t: {d: n for n, d in enumerate(a)} for t, a in idx.items()}
    tol, fee = cfg['tol'], cfg['fee']

    def bar(t, d):
        x = S[t].get(d)
        if not x or x[4] <= 0: return None
        o, h, l, c, v = x
        return (o if o > 0 else None, h if h > 0 else c, l if l > 0 else c, c, v)

    def last(t, d):
        while d >= 0 and d not in S[t]: d -= 1
        return S[t][d][3] if d >= 0 else 0

    def gapped(t, d):                      # جاب: أكبر من 10% والذيل ما رجعش
        b, n = bar(t, d), pos[t].get(d)
        if not b or not n: return False
        prev = S[t][idx[t][n-1]][3]; o, h, l, c, _ = b
        if o is None: return abs(c/prev - 1) > .205
        g = o/prev - 1
        return abs(g) > cfg['gap'] + 1e-9 and (l > prev*(1+tol) if g > 0 else h < prev*(1-tol))

    def select(d):
        rank, rets = [], []
        for t in S:
            n = pos[t].get(d)
            if n is None or n < 20: continue
            c, v = S[t][d][3], S[t][d][4]
            if not c*v > cfg['liq']: continue
            c20, c4 = S[t][idx[t][n-20]][3], S[t][idx[t][n-4]][3]
            rets.append(c/c20 - 1)
            if all(bar(t, k) and not gapped(t, k) for k in range(d-3, d+1)):
                rank.append((c/c4 - 1, t))
        rets.sort(); m = len(rets)
        med = (rets[(m-1)//2] + rets[m//2]) / 2 if m else 0
        rank.sort(key=lambda x: -x[0])
        return [t for r, t in rank if r > 0], med <= -cfg['th']

    def fill(b, ref, side):                # side: 1 شراء، -1 بيع
        o, h, l, c, _ = b; op = o or c; g = op/ref - 1
        if abs(g) > cfg['gap'] + 1e-9:     # جاب والذيل رجع
            p = ref*(1+tol if g > 0 else 1-tol)
            if (l <= p if g > 0 else h >= p): return p
        if side*g <= tol: return op
        if (l <= ref if side > 0 else h >= ref): return ref
        return c if side < 0 else None

    cash, held, plan, buy = cfg['cap'], [], None, None
    trades, equity = [], []

    def cancel(x, d):                      # تترجع التكلفة ويتشال أثرها
        nonlocal cash
        cash += x['u']*x['bp']*(1+fee) - x.get('div', 0)
        for i, v in x['marks']: equity[i] -= v
        held.remove(x); trades.append({**x, 'sd': d, 'cancel': True})

    first = max(24, cfg['first'])
    for d in range(first, len(weeks)):
        for x in [x for x in held if cfg['cancel'] and gapped(x['t'], d)]: cancel(x, d)
        for x in held:                                   # كوبون لو ماسك السهم قبل تاريخ الاستحقاق
            a = x['u']*divs.get(x['t'], {}).get(d, 0); cash += a; x['div'] = x.get('div', 0) + a
        if buy:
            free, have = 2 - len(held), {x['t'] for x in held}
            for t in buy[0]:
                if free <= 0: break
                b = bar(t, d)
                if t in have or not b: continue          # ما اتداولش: اللي بعده
                budget = cash/free; free -= 1
                if cfg['cancel'] and gapped(t, d):
                    trades.append(dict(t=t, u=0, bd=d, bp=b[0] or b[3], sd=d, cancel=True)); continue
                p = fill(b, last(t, d-1), 1)
                u = math.floor(budget/(p*(1+fee))) if p else 0
                if u < 1: continue                        # نفضل كاش
                cash -= u*p*(1+fee); held.append(dict(t=t, u=u, bd=d, bp=p, exit=0, marks=[]))
            buy = None
        for x in [x for x in held if x['exit']]:
            b = bar(x['t'], d)
            if not b: continue
            p = fill(b, last(x['t'], d-1), -1) if x['exit'] == 1 else b[3]
            cash += x['u']*p*(1-fee); held.remove(x)
            trades.append({**x, 'sd': d, 'sp': p, 'r': (p*(1-fee) + x.get('div', 0)/x['u'])/(x['bp']*(1+fee)) - 1})
        for x in held:
            if x['exit'] == 1: x['exit'] = 2
        if plan:
            buy, plan = (None if plan[1] else plan), None
        if d == 0 or weeks[d] != weeks[d-1]:
            rank, off = select(d)
            keep = set() if off else set(rank[:2])
            for x in held:
                if x['t'] not in keep: x['exit'] = x['exit'] or 1
            plan = (rank, off)
            if 'sig' in cfg: cfg['sig'][:] = [d, rank[:2], off]
        total = cash
        for x in held:
            value = x['u']*last(x['t'], d); total += value
            x['marks'].append((len(equity), value - x['u']*x['bp']*(1+fee) + x.get('div', 0)))
        equity.append(total)
    return trades, held, equity

def backtest(dates, S, cfg=CFG, hide=True, seed=None, actions=()):
    S, divs, out, log = apply_actions(dates, S, actions, cfg['divtax'])
    weeks = [(dt.date.fromisoformat(d).toordinal()) // 7 for d in dates]   # الأسبوع يبدأ الأحد
    first = next((i for i, d in enumerate(dates) if d >= cfg['start']), len(dates))
    data, key = blind(S, seed) if hide else (S, {t: (t, 1) for t in S})
    sig = []
    trades, held, eq = run(data, weeks, {**cfg, 'first': first, 'sig': sig},
                           {c: {d: a*f for d, a in divs.get(t, {}).items()} for c, (t, f) in key.items()})
    for x in trades + held:                # فك الإخفاء بعد انتهاء التنفيذ فقط
        t, f = key[x['t']]
        x.update(t=t, bp=x['bp']/f, buy=dates[x['bd']])
        if 'sd' in x: x['sell'] = dates[x['sd']]
        if 'sp' in x: x['sp'] /= f
    peak, dd = cfg['cap'], 0
    for e in eq:
        peak = max(peak, e); dd = min(dd, e/peak - 1)
    done = [x for x in trades if not x.get('cancel')]
    return dict(end=round(eq[-1] if eq else cfg['cap']), dd=round(dd*100, 1), done=len(done),
                cancelled=len(trades)-len(done), trades=trades, open=held, excluded=out, log=log,
                signal=(dates[sig[0]], [key[c][0] for c in sig[1]], sig[2]) if sig else None)

def record(dates, S, signal, path='data/signals.csv', need=.85):
    """يسجل إشارة الأسبوع مرة واحدة ومبيغيرهاش. لو البيانات ناقصة مبيسجلش."""
    if not signal: return
    day, picks, off = signal
    i = dates.index(day); have = sum(i in b for b in S.values())
    old = list(csv.reader(open(path, encoding='utf-8-sig'))) if os.path.exists(path) else []
    if any(r and r[0] == day for r in old): return
    if have < need*len(S):
        print(f'الإشارة متسجلتش: {have} سهم بس من {len(S)} محدثين يوم {day}'); return
    new = not old
    os.makedirs('data', exist_ok=True)
    with open(path, 'a', newline='', encoding='utf-8') as f:
        w = csv.writer(f)
        if new: w.writerow(['signal_date','recorded_at','action','stock1','close1','stock2','close2','stocks_updated'])
        row = [day, dt.datetime.now(dt.timezone.utc).isoformat(timespec='minutes'), 'cash' if off else 'buy']
        for t in ([] if off else picks): row += [t, round(S[t][i][3], 3)]
        w.writerow(row + ['']*(7-len(row)) + [have])

if __name__ == '__main__':
    dates, S = load(sys.argv[1])
    A = load_actions('actions.csv')
    if os.path.exists('data/events.json'):       # التوزيعات النقدية المحملة
        have = {(a['ticker'], a['ex_date']) for a in A}
        for x in json.load(open('data/events.json', encoding='utf-8'))['dividends']:
            if x.get('amount') and x.get('kind') == 'cash_dividend' and (x['ticker'], x['exDate']) not in have:
                A.append(dict(ticker=x['ticker'], ex_date=x['exDate'], kind='cash', value=str(x['amount'])))
    for name, cfg in [('قواعدك', CFG), ('واقعي: من غير إلغاء + عمولة 0.2%', {**CFG, 'cancel': False, 'fee': .002})]:
        X = backtest(dates, S, cfg, actions=A)
        print(f"{name}: رأس المال {X['end']:,} | أقصى هبوط {X['dd']}% | صفقات {X['done']} | ملغية {X['cancelled']}")
        if cfg is CFG: R = X
    record(dates, S, R['signal'])
    print('آخر بيانات', dates[-1], '| أحداث', len(A), '| أسهم مستبعدة', R['excluded'])
    for row in R['log']: print(*row)
    with open('trades.csv', 'w', newline='', encoding='utf-8-sig') as f:
        w = csv.writer(f); w.writerow(['ticker','units','buy_date','buy','sell_date','sell','status'])
        for x in R['trades'] + R['open']:
            w.writerow([x['t'], x['u'], x['buy'], round(x['bp'], 3), x.get('sell', ''), round(x['sp'], 3) if 'sp' in x else '',
                        'X' if x.get('cancel') else 'closed' if 'sp' in x else 'open'])
