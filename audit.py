#!/usr/bin/env python3
"""يطلع كل قفزة سعر مش طبيعية محتاجة تفسير، في actions_todo.csv.  python audit.py index.html"""
import sys, csv
from strategy import load

dates, S = load(sys.argv[1])
rows = []
for t, b in S.items():
    days = sorted(b)
    for p, d in zip(days, days[1:]):
        x = b[d][3]/b[p][3] - 1
        if abs(x) > .205:
            rows.append((t, dates[d], '', '', round(x*100, 1), b[p][3], b[d][3], d-p-1))
with open('actions_todo.csv', 'w', newline='', encoding='utf-8-sig') as f:
    w = csv.writer(f)
    w.writerow('ticker ex_date kind value change_pct prev_close close missing_sessions'.split()); w.writerows(sorted(rows))
print(len(rows), 'قفزة في', len({r[0] for r in rows}), 'سهم')
