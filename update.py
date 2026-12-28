"""يجيب جلسات البورصة الناقصة من سيرفر egx MCP ويكمّل الناقص من egx0 ثم yfinance (Yahoo Finance .CA) ويحفظها في data/updates.json"""
import asyncio, csv, json, os, re, sys, time, urllib.request
from collections import deque
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).parent
STORE = ROOT / "data" / "updates.json"
URL = os.getenv("EGX_URL") or "https://egx-mcp.essawy.workers.dev/mcp"
NOW = datetime.now(ZoneInfo("Africa/Cairo"))
TODAY = NOW.date().isoformat()

LIMIT = 90          # أقل من الحد اليومي للسيرفر (100 طلب/يوم)
PER_MINUTE = 9      # أقل من حد الدقيقة للسيرفر (10 طلبات/دقيقة)
EVENTS = ROOT / "data" / "events.json"
EGX0 = "https://egx0.com/api/data/csv?action=dataset&target=EGX"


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


def merge(store, ticker, closes, bars):
    """نفس منطق الصفحة: لو المصدر عدّل الأسعار القديمة (تجزئة/منحة) نعدّل القديم بنفس النسبة."""
    saved = store["bars"].setdefault(ticker, {})
    factor = store["adj"].get(ticker, 1)
    known = {d: p * factor for d, p in closes.items()}
    known.update({d: b[3] for d, b in saved.items()})
    common = sorted(set(known) & {b["date"] for b in bars})
    if common:
        day = common[-1]
        base_close = known[day]
        new_close = next(b["adjClose"] for b in bars if b["date"] == day)
        if base_close and new_close:
            f = new_close / base_close
            if abs(f - 1) > 0.005:
                store["adj"][ticker] = factor * f
                for d, b in saved.items():
                    saved[d] = [x * f for x in b[:4]] + [b[4]]
    for b in bars:
        ohlc = [b.get(k) for k in ("adjOpen", "adjHigh", "adjLow", "adjClose")]
        done = b["date"] < TODAY or (b["date"] == TODAY and NOW.hour >= 15)
        if done and all(x and x > 0 for x in ohlc):
            saved[b["date"]] = ohlc + [b.get("volume") or 0]


def _last_known_close(store, base, ticker):
    saved = store["bars"].get(ticker, {})
    if saved:
        return saved[max(saved)][3], max(saved)
    closes = base.get(ticker, {})
    if closes:
        last_d = max(closes)
        factor = store["adj"].get(ticker, 1)
        return closes[last_d] * factor, last_d
    return None, None


class RateLimiter:
    """يمنع تخطّي حد 10 طلبات/دقيقة على سيرفر egx-mcp."""
    def __init__(self, max_calls=PER_MINUTE, window=62.0):
        self.max_calls = max_calls
        self.window = window
        self.times = deque()

    async def wait(self):
        now = time.monotonic()
        while self.times and now - self.times[0] >= self.window:
            self.times.popleft()
        if len(self.times) >= self.max_calls:
            sleep_for = self.window - (now - self.times[0]) + 0.5
            if sleep_for > 0:
                await asyncio.sleep(sleep_for)
            now = time.monotonic()
            while self.times and now - self.times[0] >= self.window:
                self.times.popleft()
        self.times.append(time.monotonic())


def _is_rate_limit(msg):
    low = (msg or "").lower()
    return "rate limit" in low or "rate_limited" in low or "retry at" in low


def read_events():
    if EVENTS.exists():
        return json.loads(EVENTS.read_text(encoding="utf-8"))
    return {"checked": {}, "dividends": [], "actions": {}}


async def call(session, used, limiter, name, args, retries=1):
    for attempt in range(retries + 1):
        await limiter.wait()
        used[0] += 1
        result = await asyncio.wait_for(session.call_tool(name, args), 60)
        text = result.content[0].text
        if not result.isError:
            return json.loads(text)["data"]
        if _is_rate_limit(text) and attempt < retries:
            print(f"rate-limit on {name}, waiting 65s...")
            await asyncio.sleep(65)
            continue
        raise RuntimeError(text[:200])


async def history(session, used, limiter, ticker, start):
    bars, cursor = [], None
    while True:
        args = {"symbol": ticker, "from": start, "to": TODAY, "series": "adjusted"}
        if cursor:
            args["cursor"] = cursor
        data = await call(session, used, limiter, "get_price_history", args)
        bars += data.get("bars") or []
        cursor = data.get("nextCursor")
        if not cursor:
            return bars


async def run(store, base, events):
    from mcp import ClientSession
    from mcp.client.streamable_http import streamablehttp_client

    token = os.getenv("EGX_TOKEN")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    used, failed, names = [0], [], list(base)
    limiter = RateLimiter()

    async with streamablehttp_client(URL, headers=headers) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            known = {t: {**base[t], **{d: b[3] for d, b in store["bars"].get(t, {}).items()}} for t in names}
            dates = sorted({d for k in known.values() for d in k})
            gaps = []
            # 1) أسعار كل الأسهم: 20 في الطلب، مع احترام حد 10 طلبات/دقيقة عشان الكل يتحمّل
            for i in range(0, len(names), 20):
                batch = names[i:i + 20]
                if used[0] >= LIMIT:
                    failed += batch
                    continue
                try:
                    quotes = (await call(session, used, limiter, "get_quotes", {"symbols": batch}))["quotes"]
                except Exception as error:
                    print(batch[0], error)
                    failed += batch
                    continue
                got = {q["ticker"]: q for q in quotes}
                for t in batch:
                    q = got.get(t)
                    if not q or not q.get("tradeDate"):
                        failed.append(t)
                        continue
                    day, last = q["tradeDate"], max(known[t])
                    if day <= last and day not in store["bars"].get(t, {}):
                        continue
                    before = [d for d in dates if d < day]
                    factor = store["adj"].get(t, 1)
                    prev = known[t][last] * (1 if last in store["bars"].get(t, {}) else factor)
                    if day > last and (abs((q.get("prevClose") or prev) / prev - 1) > 0.005 or (before and last < before[-1])):
                        gaps.append((last, t))  # جلسات ناقصة أو تعديل سعر: محتاج التاريخ
                        continue
                    ohlc = [q.get(k) for k in ("open", "high", "low", "price")]
                    done = day < TODAY or (day == TODAY and NOW.hour >= 15)
                    if done and all(x and x > 0 for x in ohlc):
                        store["bars"].setdefault(t, {})[day] = ohlc + [q.get("volume") or 0]
            # 2) التوزيعات لكل الشركات بطلب واحد (والقديمة من egx0 بتفضل محفوظة)
            if used[0] < LIMIT:
                try:
                    items = (await call(session, used, limiter, "get_dividends",
                                        {"from": "2022-01-01", "to": f"{NOW.year + 1}-12-31"}))["items"]
                    seen = {(x["ticker"], x["exDate"]) for x in items}
                    events["dividends"] = items + [x for x in events["dividends"] if (x["ticker"], x["exDate"]) not in seen]
                except Exception as error:
                    print("dividends", error)
            # 3) التاريخ للأسهم اللي محتاجاه
            for last, t in sorted(gaps):
                if used[0] >= LIMIT - 30:
                    failed.append(t)
                    continue
                try:
                    merge(store, t, base[t], await history(session, used, limiter, t, last))
                except Exception as error:
                    print(t, error)
                    failed.append(t)
            # 4) أحداث الأسهم (تقسيم، مجانية، اكتتاب، تغيير اسم): الأقدم فحصاً الأول
            for t in sorted(names, key=lambda t: events["checked"].get(t, "")):
                if used[0] >= LIMIT:
                    break
                try:
                    data = await call(session, used, limiter, "get_corporate_actions", {"symbol": t, "from": "2022-01-01"})
                except Exception as error:
                    print(t, error)
                    break
                events["actions"][t] = data["items"]
                events["checked"][t] = TODAY
    print("requests", used[0])
    return failed


def _find_col(head, pattern):
    for i, h in enumerate(head):
        if re.search(pattern, h):
            return i
    return None


def _to_float(val):
    try:
        v = float(str(val).replace(",", "").strip())
        return v if v > 0 else None
    except (TypeError, ValueError):
        return None


def _to_iso_date(val):
    if not val:
        return None
    s = str(val).strip()[:10]
    try:
        return datetime.fromisoformat(s).date().isoformat()
    except ValueError:
        return None


def check_and_fill_egx0(store, base, missing, target_date):
    """مراجعة الأسعار بملف egx0 وتكملة الأسهم الناقصة (طلب واحد). فشله ما يوقفش التحميل."""
    try:
        req = urllib.request.Request(EGX0, headers={"User-Agent": "egx-lashen"})
        text = urllib.request.urlopen(req, timeout=30).read().decode("utf-8-sig")
        rows = list(csv.reader(text.splitlines()))
        if not rows:
            return {"error": "empty csv"}
        head = [h.strip().lower() for h in rows[0]]
        it = _find_col(head, r"ticker|symbol|code")
        ip = _find_col(head, r"^(price|close|last)")
        if it is None or ip is None:
            return {"error": f"unexpected columns: {head}"}
        io = _find_col(head, r"\bopen\b")
        ih = _find_col(head, r"\bhigh\b")
        il = _find_col(head, r"\blow\b")
        iv = _find_col(head, r"vol")
        id_ = _find_col(head, r"date|time")

        other = {}
        for r in rows[1:]:
            if len(r) <= max(it, ip):
                continue
            t = r[it].split(".")[0].strip().upper()
            c = _to_float(r[ip])
            if not t or c is None:
                continue
            o = _to_float(r[io]) if io is not None and io < len(r) else None
            h = _to_float(r[ih]) if ih is not None and ih < len(r) else None
            l = _to_float(r[il]) if il is not None and il < len(r) else None
            v = _to_float(r[iv]) if iv is not None and iv < len(r) else 0
            d = _to_iso_date(r[id_]) if id_ is not None and id_ < len(r) else None
            other[t] = {"open": o or c, "high": h or c, "low": l or c, "close": c, "volume": v or 0, "date": d}
    except Exception as error:
        return {"error": f"{type(error).__name__}: {error}"[:200]}

    diff = [t for t in base if t in other and store["bars"].get(t)
            and abs(other[t]["close"] / store["bars"][t][max(store["bars"][t])][3] - 1) > 0.01]

    filled = []
    skipped_jump = []
    for t in list(missing):
        item = other.get(t)
        if not item:
            continue
        day = item["date"] or target_date
        done = day < TODAY or (day == TODAY and NOW.hour >= 15)
        if not done:
            continue
        prev_p, _ = _last_known_close(store, base, t)
        if prev_p and abs(item["close"] / prev_p - 1) > 0.205:
            skipped_jump.append(t)
            continue
        store["bars"].setdefault(t, {})[day] = [item["open"], item["high"], item["low"], item["close"], item["volume"]]
        filled.append(t)

    return {
        "found": sum(t in other for t in base),
        "filled_count": len(filled),
        "filled": filled,
        "skipped_jump": skipped_jump,
        "different": diff,
        "new": sorted(set(other) - set(base)),
    }


def fill_from_yfinance(store, base, missing):
    """المصدر التالت (Yahoo Finance .CA): يكمّل فقط الأسهم اللي لسه ناقصة بعد egx-mcp و egx0."""
    missing = sorted(set(missing))
    if not missing:
        return {"needed": 0, "filled_count": 0, "filled": [], "missing_after": []}
    try:
        import yfinance as yf
    except Exception as error:
        return {"error": f"yfinance unavailable: {error}"[:200], "needed": len(missing)}

    filled = []
    skipped = []
    for t in missing:
        try:
            df = yf.Ticker(f"{t}.CA").history(period="1mo", interval="1d", auto_adjust=True)
            if df is None or df.empty:
                continue
            bars = []
            for idx, row in df.iterrows():
                day = idx.strftime("%Y-%m-%d")
                o, h, l, c = _to_float(row.get("Open")), _to_float(row.get("High")), _to_float(row.get("Low")), _to_float(row.get("Close"))
                v = _to_float(row.get("Volume")) or 0
                if all(x is not None for x in (o, h, l, c)):
                    bars.append({"date": day, "adjOpen": o, "adjHigh": h, "adjLow": l, "adjClose": c, "volume": v})
            if not bars:
                continue
            # نتأكد من عدم وجود قفزة سعر غير منطقية لو مفيش يوم مشترك للتعديل
            known_dates = set(base.get(t, {})) | set(store["bars"].get(t, {}))
            if not (known_dates & {b["date"] for b in bars}):
                prev_p, _ = _last_known_close(store, base, t)
                if prev_p and abs(bars[-1]["adjClose"] / prev_p - 1) > 0.205:
                    skipped.append(t)
                    continue
            before_max = max(store["bars"].get(t, {}), default="")
            merge(store, t, base[t], bars)
            after_max = max(store["bars"].get(t, {}), default="")
            if after_max and after_max > before_max:
                filled.append(t)
        except Exception as error:
            print("yfinance", t, error)

    still_missing = [t for t in missing if t not in filled]
    return {
        "needed": len(missing),
        "filled_count": len(filled),
        "filled": filled,
        "skipped_jump": skipped,
        "missing_after": still_missing,
    }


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
    if STORE.exists():
        store = json.loads(STORE.read_text(encoding="utf-8"))
    else:
        store = {"bars": {}, "adj": {}, "meta": {}}
    base = base_series()
    events = read_events()
    error, failed = "", list(base)
    try:
        failed = asyncio.run(run(store, base, events))
    except BaseException as e:  # أخطاء الاتصال بتيجي أحياناً كمجموعة
        inner = getattr(e, "exceptions", [e])[0]
        inner = getattr(inner, "exceptions", [inner])[0]
        error = f"{type(inner).__name__}: {inner}"[:300]
        print(error)

    # تحديد أحدث جلسة وصلنا لها، ومعرفة أي أسهم ناقصة فعلاً
    latest = max(max([*c, *store["bars"].get(t, {})]) for t, c in base.items())
    missing = sorted(set(failed) | {t for t, c in base.items() if latest not in c and latest not in store["bars"].get(t, {})})

    # 2) egx0 يراجع الأسعار ويكمّل الناقص
    egx0_meta = check_and_fill_egx0(store, base, missing, latest)
    filled_by_egx0 = set(egx0_meta.get("filled", []))
    missing_after_egx0 = [t for t in missing if t not in filled_by_egx0]

    # 3) المصدر التالت: yfinance (Yahoo Finance .CA) يكمّل اللي لسه ناقص
    yf_meta = fill_from_yfinance(store, base, missing_after_egx0)
    filled_by_yf = set(yf_meta.get("filled", []))
    still_missing = [t for t in missing_after_egx0 if t not in filled_by_yf]

    # تحديث أحدث جلسة وعدد الأسهم بعد المصادر التلاتة
    latest = max(max([*c, *store["bars"].get(t, {})]) for t, c in base.items())
    updated = sum(latest in c or latest in store["bars"].get(t, {}) for t, c in base.items())
    store["meta"] = {
        "run": NOW.isoformat(timespec="minutes"),
        "latest": latest,
        "updated": updated,
        "total": len(base),
        "failed": len(still_missing),
        "error": error,
        "egx0": egx0_meta,
        "yfinance": yf_meta,
        "egx0_dividends": egx0_dividends(events),
    }
    EVENTS.parent.mkdir(parents=True, exist_ok=True)
    EVENTS.write_text(json.dumps(events, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    STORE.write_text(json.dumps(store, separators=(",", ":")), encoding="utf-8")
    print(store["meta"])
    if len(still_missing) > len(base) / 2:
        sys.exit(1)


if __name__ == "__main__":
    main()
