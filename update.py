"""يجيب جلسات البورصة الناقصة ويحفظها في data/updates.json
الترتيب: 1) سيرفر egx  2) egx0  3) Yahoo Finance (مؤقت، ويتراجع من 1 أو 2 أول ما يفتحوا)"""
import asyncio, csv, json, os, re, sys, time, urllib.error, urllib.request
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).parent
STORE = ROOT / "data" / "updates.json"
URL = os.getenv("EGX_URL") or "https://egx-mcp.essawy.workers.dev/mcp"
NOW = datetime.now(ZoneInfo("Africa/Cairo"))
TODAY = NOW.date().isoformat()


def base_series():
    for line in (ROOT / "index.html").open(encoding="utf-8"):
        if line.startswith("let DATA="):
            data = json.JSONDecoder().raw_decode(line[9:])[0]
            break
    out = {}
    for ticker, gaps, prices, _ in data["stocks"]:
        i, rows = -1, {}
        for gap, price in zip(gaps, prices):
            i += gap
            rows[data["dates"][i]] = price
        out[ticker] = rows
    return out


MAX_MOVE = 0.22  # حد البورصة اليومي 20%، أي فرق أكبر يبقى تقسيم أو بيانات غلط


def expected_session():
    """آخر جلسة المفروض تكون خلصت (الأحد للخميس). الإجازات الرسمية مش محسوبة."""
    day = NOW.date() if NOW.hour >= 15 else NOW.date() - timedelta(days=1)
    while day.weekday() in (4, 5):  # الجمعة والسبت
        day -= timedelta(days=1)
    return day.isoformat()


def finished(day):
    return day < TODAY or (day == TODAY and NOW.hour >= 15)


def closes_of(store, base, t, trusted=False):
    """أسعار الإغلاق المحفوظة. trusted=True يشيل أيام ياهو اللي لسه ما اتراجعتش."""
    factor = store["adj"].get(t, 1)
    out = {d: p * factor for d, p in base[t].items()}
    pending = store["pending"].get(t, {})
    out.update({d: b[3] for d, b in store["bars"].get(t, {}).items() if not (trusted and d in pending)})
    return out


def save_bar(store, t, day, bar, provisional=""):
    store["bars"].setdefault(t, {})[day] = bar
    if provisional:
        store["pending"].setdefault(t, {})[day] = provisional
    else:
        store["pending"].get(t, {}).pop(day, None)
        if not store["pending"].get(t):
            store["pending"].pop(t, None)


def merge(store, ticker, closes, bars):
    """نفس منطق الصفحة: لو المصدر عدّل الأسعار القديمة (تجزئة/منحة) نعدّل القديم بنفس النسبة."""
    saved = store["bars"].setdefault(ticker, {})
    factor = store["adj"].get(ticker, 1)
    pending = store["pending"].get(ticker, {})
    known = {d: p * factor for d, p in closes.items()}
    known.update({d: b[3] for d, b in saved.items() if d not in pending})  # ياهو ما يدخلش في المقارنة
    common = sorted(set(known) & {b["date"] for b in bars})
    if common:
        day = common[-1]
        f = next(b["adjClose"] for b in bars if b["date"] == day) / known[day]
        if abs(f - 1) > 0.005:
            store["adj"][ticker] = factor * f
            for d, b in saved.items():
                saved[d] = [x * f for x in b[:4]] + [b[4]]
    got = set()
    for b in bars:
        ohlc = [b.get(k) for k in ("adjOpen", "adjHigh", "adjLow", "adjClose")]
        if finished(b["date"]) and all(x and x > 0 for x in ohlc):
            save_bar(store, ticker, b["date"], ohlc + [b.get("volume") or 0])
            got.add(b["date"])
    # يوم من ياهو جوه فترة السيرفر ومش موجود عنده = يوم غلط
    if got:
        for d in [d for d in store["pending"].get(ticker, {}) if min(got) < d < max(got) and d not in got]:
            saved.pop(d, None)
            store["pending"][ticker].pop(d)


async def history(session, used, ticker, start):
    bars, cursor = [], None
    while True:
        args = {"symbol": ticker, "from": start, "to": TODAY, "series": "adjusted"}
        if cursor:
            args["cursor"] = cursor
        data = await call(session, used, "get_price_history", args)
        bars += data.get("bars") or []
        cursor = data.get("nextCursor")
        if not cursor:
            return bars


LIMIT = 90  # أقل من حد السيرفر (حوالي 100 طلب في اليوم)
EVENTS_PER_RUN = 30  # نسيب طلبات لتشغيل تاني في نفس اليوم
EVENTS = ROOT / "data" / "events.json"
EGX0 = "https://egx0.com/api/data/csv?action=dataset&target=EGX"


def read_events():
    if EVENTS.exists():
        return json.loads(EVENTS.read_text(encoding="utf-8"))
    return {"checked": {}, "dividends": [], "actions": {}}


async def call(session, used, name, args):
    used[0] += 1
    result = await asyncio.wait_for(session.call_tool(name, args), 60)
    text = result.content[0].text
    if result.isError:
        raise RuntimeError(text[:200])
    return json.loads(text)["data"]


def quota_error(error):
    return bool(re.search(r"429|rate.?limit|quota|too many|daily limit", str(error), re.I))


async def run(store, base, events):
    from mcp import ClientSession
    from mcp.client.streamable_http import streamablehttp_client

    token = os.getenv("EGX_TOKEN")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    used, names = [0], list(base)
    async with streamablehttp_client(URL, headers=headers) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            known = {t: closes_of(store, base, t, trusted=True) for t in names}
            # الناقص واللي محتاج مراجعة بس، الأقدم الأول وبعدين أبجدي
            need = sorted((t for t in names if max(known[t]) < expected_session() or store["pending"].get(t)),
                          key=lambda t: (max(known[t]), t))
            quotes, errors, stop = {}, 0, False
            # 1) الأسعار: 20 سهم في الطلب
            for i in range(0, len(need), 20):
                if used[0] >= LIMIT:
                    break
                try:
                    data = await call(session, used, "get_quotes", {"symbols": need[i:i + 20]})
                    quotes.update({q["ticker"]: q for q in data["quotes"]})
                    errors = 0
                except Exception as error:
                    print(need[i], error)
                    errors += 1
                    if quota_error(error) or errors >= 3:
                        stop = True  # الطلبات خلصت: ننتقل للمصدر اللي بعده
                        break
            dates = {d for k in known.values() for d in k} | {d for v in store["bars"].values() for d in v}
            dates = sorted(dates | {q["tradeDate"] for q in quotes.values() if q.get("tradeDate")})
            gaps = []
            for t in need:
                q = quotes.get(t)
                if not q or not q.get("tradeDate"):
                    continue
                day, last = q["tradeDate"], max(known[t])
                if day <= last and day not in store["bars"].get(t, {}):
                    continue
                before = [d for d in dates if d < day]
                factor = store["adj"].get(t, 1)
                prev = closes_of(store, base, t)[last] if last in store["bars"].get(t, {}) else base[t][last] * factor
                if day > last and (abs((q.get("prevClose") or prev) / prev - 1) > 0.005 or (before and last < before[-1])):
                    gaps.append((last, t))  # جلسات ناقصة أو تعديل سعر: محتاج التاريخ
                    continue
                ohlc = [q.get(k) for k in ("open", "high", "low", "price")]
                if finished(day) and all(x and x > 0 for x in ohlc):
                    save_bar(store, t, day, ohlc + [q.get("volume") or 0])
            # 2) التاريخ للأسهم اللي محتاجاه (قبل أي طلبات تانية)
            for last, t in sorted(gaps):
                if stop or used[0] >= LIMIT:
                    break
                try:
                    merge(store, t, base[t], await history(session, used, t, last))
                except Exception as error:
                    print(t, error)
                    stop = quota_error(error)
            # 3) التوزيعات لكل الشركات بطلب واحد (والقديمة من egx0 بتفضل محفوظة)
            if not stop and used[0] < LIMIT:
                try:
                    items = (await call(session, used, "get_dividends",
                                        {"from": "2022-01-01", "to": f"{NOW.year + 1}-12-31"}))["items"]
                    seen = {(x["ticker"], x["exDate"]) for x in items}
                    events["dividends"] = items + [x for x in events["dividends"] if (x["ticker"], x["exDate"]) not in seen]
                except Exception as error:
                    print("dividends", error)
                    stop = quota_error(error)
            # 4) أحداث الأسهم (تقسيم، مجانية، اكتتاب، تغيير اسم): الأقدم فحصاً الأول
            week_ago = (NOW.date() - timedelta(days=7)).isoformat()
            old = [t for t in names if events["checked"].get(t, "") < week_ago]
            for t in sorted(old, key=lambda t: events["checked"].get(t, ""))[:EVENTS_PER_RUN]:
                if stop or used[0] >= LIMIT:
                    break
                try:
                    data = await call(session, used, "get_corporate_actions", {"symbol": t, "from": "2022-01-01"})
                except Exception as error:
                    print(t, error)
                    break
                events["actions"][t] = data["items"]
                events["checked"][t] = TODAY
                await asyncio.sleep(0.5)
    print("requests", used[0])


def iso_day(text):
    text = text.strip()[:10]
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%Y/%m/%d", "%d-%m-%Y"):
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            pass
    return ""


def plausible(store, base, t, day, close):
    """السعر الجديد لازم يكون قريب من آخر إغلاق قبله."""
    closes = closes_of(store, base, t, trusted=True)
    before = [d for d in closes if d < day]
    return bool(before) and abs(close / closes[max(before)] - 1) <= MAX_MOVE


def number(row, i):
    try:
        return float(row[i].replace(",", "")) if i is not None else 0
    except (ValueError, IndexError):
        return 0


def load_egx0(store, base):
    """ملف egx0 (طلب واحد): يكمّل الأسهم الناقصة ويراجع أيام ياهو."""
    try:
        req = urllib.request.Request(EGX0, headers={"User-Agent": "egx-lashen"})
        text = urllib.request.urlopen(req, timeout=30).read().decode("utf-8-sig")
        rows = list(csv.reader(text.splitlines()))
        head = [h.strip().lower() for h in rows[0]]

        def col(pattern):
            return next((i for i, h in enumerate(head) if re.search(pattern, h)), None)

        it, ip = col("ticker|symbol|code"), col("^(price|close|last)(?!.*(date|time))")
        idate = col("date|^time|updated")
        io, ih, il, iv = col("^open"), col("^high"), col("^low"), col("^vol")
        if it is None or ip is None:
            return {"error": "أعمدة غير معروفة", "columns": head}
        other = {r[it].split(".")[0].upper(): r for r in rows[1:] if len(r) > max(it, ip) and number(r, ip) > 0}
    except Exception as error:
        return {"error": f"{type(error).__name__}: {error}"[:200]}

    # لو الملف من غير تاريخ: نقبله بس لو أغلبه مطابق لأسعار egx لآخر جلسة
    proven = ""
    if idate is None:
        day = expected_session()
        same = [abs(number(other[t], ip) / store["bars"][t][day][3] - 1) <= 0.005 for t in base
                if t in other and day in store["bars"].get(t, {}) and day not in store["pending"].get(t, {})]
        if len(same) >= 10 and sum(same) >= 0.9 * len(same):
            proven = day
    added, different = 0, []
    for t in base:
        if t not in other:
            continue
        r, close = other[t], number(other[t], ip)
        day = iso_day(r[idate]) if idate is not None and idate < len(r) else proven
        if not day or not finished(day):
            continue
        saved = store["bars"].get(t, {}).get(day)
        provisional = store["pending"].get(t, {}).get(day)
        if saved and not provisional:  # من سيرفر egx: نقارن بس
            if abs(close / saved[3] - 1) > 0.01:
                different.append(t)
            continue
        if (day in base[t]) or not plausible(store, base, t, day, close):
            continue
        ohlc = [number(r, io), number(r, ih), number(r, il)]
        full = all(x > 0 for x in ohlc)
        save_bar(store, t, day, (ohlc if full else [close] * 3) + [close, number(r, iv)],
                 "" if full else "egx0")  # إغلاق بس: يتراجع من egx بعدين
        added += 1
    return {"added": added, "found": sum(t in other for t in base), "different": different,
            "new": sorted(set(other) - set(base)), "columns": head}


def load_yahoo(store, base):
    """آخر حل للأسهم اللي لسه ناقصة. بيانات ياهو لمصر ضعيفة فبتتعلّم للمراجعة."""
    target = expected_session()
    missing = sorted((t for t in base if max(closes_of(store, base, t)) < target),
                     key=lambda t: (max(closes_of(store, base, t)), t))
    added, errors, unknown, rejected = 0, 0, 0, []
    for t in missing:
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{t}.CA?range=3mo&interval=1d"
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            data = json.load(urllib.request.urlopen(req, timeout=30))["chart"]["result"][0]
            q = data["indicators"]["quote"][0]
            days = {}
            for i, stamp in enumerate(data.get("timestamp") or []):
                bar = [q[k][i] for k in ("open", "high", "low", "close")]
                if all(x and x > 0 for x in bar) and q["volume"][i]:  # حجم صفر = يوم وهمي
                    day = datetime.fromtimestamp(stamp, ZoneInfo("Africa/Cairo")).date().isoformat()
                    days[day] = [round(x, 4) for x in bar] + [q["volume"][i]]
            errors = 0
        except urllib.error.HTTPError as error:
            if error.code == 404:
                unknown += 1
                continue
            errors += 1
            print("yahoo", t, error)
        except Exception as error:
            errors += 1
            print("yahoo", t, error)
        if errors:
            if errors >= 5:
                break  # ياهو قافل الطلبات
            continue
        closes = closes_of(store, base, t, trusted=True)
        last = max(closes)
        if last in days and abs(days[last][3] / closes[last] - 1) > 0.05:
            rejected.append(t)  # سعر ياهو مش مطابق لآخر يوم مؤكد
            continue
        new = False
        for day in sorted(days):
            if day > last and finished(day) and day not in store["bars"].get(t, {}):
                if not plausible(store, base, t, day, days[day][3]):
                    rejected.append(t)
                    break
                save_bar(store, t, day, days[day], "yahoo")
                new = True
        added += new
        time.sleep(0.3)
    return {"asked": len(missing), "added": added, "unknown": unknown, "rejected": rejected}


def egx0_dividends(events):
    """توزيعات egx0 (طلب واحد). الملف بيتحفظ زي ما هو، واللي ناقص من سيرفر egx بيتضاف."""
    try:
        req = urllib.request.Request(EGX0.replace("target=EGX", "target=DIVIDENDS_EGX"), headers={"User-Agent": "egx-lashen"})
        text = urllib.request.urlopen(req, timeout=30).read().decode("utf-8-sig")
        (ROOT / "data" / "egx0_dividends.csv").write_text(text, encoding="utf-8")
        rows = list(csv.reader(text.splitlines()))
        head = [h.strip().lower() for h in rows[0]]
        col = lambda p: next(i for i, h in enumerate(head) if re.search(p, h))
        it, idate, iamt = col("ticker|symbol|code"), col(r"ex.?date|^ex|date"), col("amount|dividend|value|cash")
        have = {(x["ticker"], x["exDate"]) for x in events["dividends"]}
        added = 0
        for r in rows[1:]:
            try:
                t, day, amount = r[it].split(".")[0].upper(), r[idate][:10], float(r[iamt])
                datetime.fromisoformat(day)
            except (ValueError, IndexError):
                continue
            if (t, day) not in have:
                have.add((t, day))
                events["dividends"].append({"ticker": t, "exDate": day, "amount": amount, "kind": "cash_dividend", "source": "egx0"})
                added += 1
        return {"added": added, "columns": head}
    except Exception as error:
        return {"error": f"{type(error).__name__}: {error}"[:200]}


def main():
    STORE.parent.mkdir(exist_ok=True)  # أول تشغيل: المجلد ممكن ما يكونش موجود
    store = json.loads(STORE.read_text(encoding="utf-8")) if STORE.exists() else {"bars": {}, "adj": {}}
    store.setdefault("pending", {})  # أيام محتاجة مراجعة: {السهم: {اليوم: المصدر}}
    base = base_series()
    events = read_events()
    error = ""
    try:
        asyncio.run(run(store, base, events))
    except BaseException as e:  # أخطاء الاتصال بتيجي أحياناً كمجموعة
        inner = getattr(e, "exceptions", [e])[0]
        inner = getattr(inner, "exceptions", [inner])[0]
        error = f"{type(inner).__name__}: {inner}"[:300]
        print(error)
    egx0 = load_egx0(store, base)
    yahoo = load_yahoo(store, base)

    # العدد من البيانات المحفوظة فعلاً، مش من الأخطاء
    have = {t: set(c) | set(store["bars"].get(t, {})) for t, c in base.items()}
    counts = Counter(d for days in have.values() for d in days)
    latest = max(d for d, n in counts.items() if n >= min(5, len(base)))
    missing = sorted(t for t, days in have.items() if latest not in days)
    store["meta"] = {"run": NOW.isoformat(timespec="minutes"), "latest": latest,
                     "updated": len(base) - len(missing), "total": len(base), "failed": len(missing),
                     "missing": missing, "pending": sum(latest in v for v in store["pending"].values()),
                     "error": error, "egx0": egx0, "yahoo": yahoo, "egx0_dividends": egx0_dividends(events)}
    EVENTS.write_text(json.dumps(events, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    STORE.write_text(json.dumps(store, separators=(",", ":")), encoding="utf-8")
    meta = store["meta"]
    print("updated", meta["updated"], "/", meta["total"], "| missing", meta["failed"], "| latest", latest)
    print("egx  :", error or "connected")
    print("egx0 :", {k: (v[:10] if isinstance(v, list) else v) for k, v in egx0.items()})
    print("yahoo:", {k: (v[:10] if isinstance(v, list) else v) for k, v in yahoo.items()})
    # نفشل التشغيل بس لو مفيش أي سهم محدث، عشان اللي اتحمل قبل كده يتحفظ ويظهر
    if not meta["updated"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
