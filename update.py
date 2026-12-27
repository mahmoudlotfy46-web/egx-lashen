"""يجيب جلسات البورصة الناقصة من سيرفر egx MCP ويحفظها في data/updates.json"""
import asyncio, json, os, sys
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


async def run(store, base):
    from mcp import ClientSession
    from mcp.client.streamable_http import streamablehttp_client

    token = os.getenv("EGX_TOKEN")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    failed, streak = [], 0
    async with streamablehttp_client(URL, headers=headers) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            for n, (ticker, closes) in enumerate(base.items()):
                last = max([*closes, *store["bars"].get(ticker, {})])
                try:
                    merge(store, ticker, closes, await history(session, ticker, last))
                    streak = 0
                except Exception as error:
                    print(ticker, error)
                    failed.append(ticker)
                    streak += 1
                    if streak >= 10:  # المصدر واقف أو وصلنا للحد
                        failed += list(base)[n + 1:]
                        break
                await asyncio.sleep(0.5)
    return failed


def main():
    store = json.loads(STORE.read_text(encoding="utf-8"))
    base = base_series()
    error, failed = "", list(base)
    try:
        failed = asyncio.run(run(store, base))
    except BaseException as e:  # أخطاء الاتصال بتيجي أحياناً كمجموعة
        inner = getattr(e, "exceptions", [e])[0]
        inner = getattr(inner, "exceptions", [inner])[0]
        error = f"{type(inner).__name__}: {inner}"[:300]
        print(error)
    latest = max(max([*c, *store["bars"].get(t, {})]) for t, c in base.items())
    updated = sum(latest in c or latest in store["bars"].get(t, {}) for t, c in base.items())
    store["meta"] = {"run": NOW.isoformat(timespec="minutes"), "latest": latest, "updated": updated,
                     "total": len(base), "failed": len(failed), "error": error}
    STORE.write_text(json.dumps(store, separators=(",", ":")), encoding="utf-8")
    print(store["meta"])
    if len(failed) > len(base) / 2:
        sys.exit(1)


if __name__ == "__main__":
    main()
