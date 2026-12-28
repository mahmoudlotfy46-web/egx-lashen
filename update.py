def load_egx0_ohlcv(store, base):
    """تحميل بيانات OHLCV من egx0 مباشرة لاستكمال الأسهم الناقصة بدون إيقاف."""
    try:
        req = urllib.request.Request(EGX0, headers={"User-Agent": "egx-lashen"})
        text = urllib.request.urlopen(req, timeout=30).read().decode("utf-8-sig")
        rows = list(csv.reader(text.splitlines()))
        head = [h.strip().lower() for h in rows[0]]
        col = lambda p: next((i for i, h in enumerate(head) if re.search(p, h)), None)

        it = col(r"ticker|symbol|code")
        ic = col(r"^(price|close|last)")
        io = col(r"^open")
        ih = col(r"^high")
        il = col(r"^low")
        iv = col(r"vol")
        idate = col(r"date|time")

        if it is None or ic is None:
            return {"error": f"missing ticker/close columns: {head}"}

        added, updated, seen = 0, 0, set()
        for r in rows[1:]:
            try:
                t = r[it].split(".")[0].upper()
                c = float(r[ic])
                if not c or c <= 0:
                    continue
                o = float(r[io]) if io is not None and r[io] else c
                h = float(r[ih]) if ih is not None and r[ih] else c
                l = float(r[il]) if il is not None and r[il] else c
                v = float(r[iv]) if iv is not None and r[iv] else 0
                day = r[idate][:10] if idate is not None and r[idate] else TODAY
            except (ValueError, IndexError):
                continue

            if t not in base:
                continue
            seen.add(t)
            saved = store["bars"].setdefault(t, {})
            # نحفظ السهم لو التاريخ مش موجود عنده أو أحدث من آخر تاريخ محفوظ
            if day not in saved:
                saved[day] = [o, h, l, c, v]
                added += 1
            else:
                updated += 1

        return {"found": len(seen), "added": added, "updated": updated,
                "new": sorted(seen - set(base))}
    except Exception as error:
        return {"error": f"{type(error).__name__}: {error}"[:200]}


def main():
    store = json.loads(STORE.read_text(encoding="utf-8"))
    base = base_series()
    events = read_events()
    error, failed = "", list(base)

    # 1) تحميل OHLCV من سيرفر MCP أولاً
    try:
        failed = asyncio.run(run(store, base, events))
    except BaseException as e:  # أخطاء الاتصال بتيجي أحياناً كمجموعة
        inner = getattr(e, "exceptions", [e])[0]
        inner = getattr(inner, "exceptions", [inner])[0]
        error = f"{type(inner).__name__}: {inner}"[:300]
        print(error)

    # 2) استكمال تحميل OHLCV من egx0 مباشرة لأي سهم ناقص بدون توقف
    egx0_res = load_egx0_ohlcv(store, base)

    # 3) حساب آخر تاريخ وعدد الأسهم المحدّثة بعد المصدرين معاً
    latest = max(max([*c, *store["bars"].get(t, {})]) for t, c in base.items())
    updated = sum(latest in c or latest in store["bars"].get(t, {}) for t, c in base.items())
    ohlcv_done = not error and not failed

    # 4) التوزيعات (لا تعمل إلا بعد اكتمال تحميل OHLCV بالكامل)
    div_res = egx0_dividends(events) if ohlcv_done else {"skipped": "waiting for OHLCV completion"}

    store["meta"] = {
        "run": NOW.isoformat(timespec="minutes"),
        "latest": latest,
        "updated": updated,
        "total": len(base),
        "failed": len(failed),
        "ohlcv_done": ohlcv_done,
        "error": error,
        "egx0": egx0_res,
        "egx0_dividends": div_res,
    }
    EVENTS.write_text(json.dumps(events, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    STORE.write_text(json.dumps(store, separators=(",", ":")), encoding="utf-8")
    print(store["meta"])
    if len(failed) > len(base) / 2 and egx0_res.get("added", 0) == 0:
        sys.exit(1)