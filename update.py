"""يجيب جلسات البورصة الناقصة من سيرفر egx MCP ويحفظها في data/updates.json"""
import asyncio, csv, json, os, re, sys, urllib.request
from datetime import datetime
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


def merge(store, ticker, closes, bars):
    """نفس منطق الصفحة: لو المصدر عدّل الأسعار القديمة (تجزئة/منحة) نعدّل القديم بنفس النسبة."""
    saved = store["bars"].setdefault(ticker, {})
    factor = store["adj"].get(ticker, 1)
    known = {d: p * factor for d, p in closes.items()}
    known.update({d: b[3] for d, b in saved.items()})
    common = sorted(set(known) & {b["date"] for b in bars})
    if common:
        day = common[-1]
        f = next(b["adjClose"] for b in bars if b["date"] == day) / known[day]
        if abs(f - 1) > 0.005:
            store["adj"][ticker] = factor * f
            for d, b in saved.items():
                saved[d] = [x * f for x in b[:4]] + [b[4]]
    for b in bars:
        ohlc = [b.get(k) for k in ("adjOpen", "adjHigh", "adjLow", "adjClose")]
        done = b["date"] < TODAY or (b["date"] == TODAY and NOW.hour >= 15)
        if done and all(x and x > 0 for x in ohlc):
            saved[b["date"]] = ohlc + [b.get("volume") or 0]


async def history(session, ticker, start):
    bars, cursor = [], None
    while True:
        args = {"symbol": ticker, "from": start, "to": TODAY, "series": "adjusted"}
        if cursor:
            args["cursor"] = cursor
        result = await asyncio.wait_for(session.call_tool("get_price_history", args), 60)
        text = result.content[0].text
        if result.isError:
            raise RuntimeError(text[:200])
        data = json.loads(text)["data"]
        bars += data.get("bars") or []
        cursor = data.get("nextCursor")
        if not cursor:
            return bars


LIMIT = 90  # أقل من حد السيرفر (حوالي 100 طلب في اليوم)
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


async def run(store, base, events):
    from mcp import ClientSession
    from mcp.client.streamable_http import streamablehttp_client

    token = os.getenv("EGX_TOKEN")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    used, failed, names = [0], [], list(base)
    async with streamablehttp_client(URL, headers=headers) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            known = {t: {**base[t], **{d: b[3] for d, b in store["bars"].get(t, {}).items()}} for t in names}
            dates = sorted({d for k in known.values() for d in k})
            gaps = []
            # 1) أسعار كل الأسهم: 20 في الطلب، حوالي 13 طلب
            for i in range(0, len(names), 20):
                batch = names[i:i + 20]
                try:
                    quotes = (await call(session, used, "get_quotes", {"symbols": batch}))["quotes"]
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
            try:
                items = (await call(session, used, "get_dividends",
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
                    merge(store, t, base[t], await history(session, t, last))
                    used[0] += 1
                except Exception as error:
                    print(t, error)
                    failed.append(t)
            # 4) أحداث الأسهم (تقسيم، مجانية، اكتتاب، تغيير اسم): الأقدم فحصاً الأول
            for t in sorted(names, key=lambda t: events["checked"].get(t, "")):
                if used[0] >= LIMIT:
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
    return failed


def egx0_complete(store, base, failed):
    """إكمال الأسهم الناقصة أو التي فشل تحميلها من egx باستخدام egx0"""
    try:
        req = urllib.request.Request(EGX0, headers={"User-Agent": "egx-lashen"})
        text = urllib.request.urlopen(req, timeout=30).read().decode("utf-8-sig")
        rows = list(csv.reader(text.splitlines()))
        head = [h.strip().lower() for h in rows[0]]
        it = next(i for i, h in enumerate(head) if re.search("ticker|symbol|code", h))
        ip = next(i for i, h in enumerate(head) if re.match("price|close|last", h))
        idate = next((i for i, h in enumerate(head) if re.search(r"date|time", h)), None)
        
        added_count = 0
        for r in rows[1:]:
            if len(r) <= max(it, ip):
                continue
            t = r[it].split(".")[0].upper()
            if t in failed or t not in store.get("bars", {}):
                try:
                    price = float(r[ip])
                    day = r[idate][:10] if idate and len(r[idate]) >= 10 else TODAY
                    if price > 0:
                        store.setdefault("bars", {}).setdefault(t, {})[day] = [price, price, price, price, 0]
                        added_count += 1
                except Exception:
                    continue
        return {"completed_from_egx0": added_count}
    except Exception as error:
        return {"error": f"{type(error).__name__}: {error}"[:200]}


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
    store = json.loads(STORE.read_text(encoding="utf-8"))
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
    latest = max(max([*c, *store["bars"].get(t, {})]) for t, c in base.items())
    updated = sum(latest in c or latest in store["bars"].get(t, {}) for t, c in base.items())
    
    # إكمال الأسهم الناقصة أو التي فشل تحميلها من egx باستخدام egx0
    egx0_result = egx0_complete(store, base, failed)
    
    store["meta"] = {"run": NOW.isoformat(timespec="minutes"), "latest": latest, "updated": updated,
                     "total": len(base), "failed": len(failed), "error": error,
                     "egx0": egx0_result, "egx0_dividends": egx0_dividends(events)}
    EVENTS.write_text(json.dumps(events, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    STORE.write_text(json.dumps(store, separators=(",", ":")), encoding="utf-8")
    print(store["meta"])
    if len(failed) > len(base) / 2:
        sys.exit(1)


if __name__ == "__main__":
    main()
