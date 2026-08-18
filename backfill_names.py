# -*- coding: utf-8 -*-
"""
Дополнить уже залитые заявки именами менеджеров (по recent_zayavki.json).
Безопасно: перешлёт upsert на /ingest/request, заявки на доске уже есть — обновятся.
"""
import os, sys, io, re, json, time, urllib.request

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

PLATFORM = os.environ.get("PLATFORM_URL", "http://127.0.0.1:8090")
TOKEN    = os.environ.get("PLATFORM_TOKEN", "arkona")
RECENT   = r"C:\Users\kamne\Downloads\forwarder_extracted\recent_zayavki.json"

# попросим у форвардера актуальный кэш имён (если запущен)
NAMES = {}
try:
    sys.path.insert(0, r"C:\Users\kamne\Downloads\forwarder_extracted")
    import max_listener as ml  # noqa  — импорт безопасен, не подключается
    NAMES = dict(ml._NAME_CACHE)
except Exception as e:
    print("warn: не удалось взять кэш имён:", e)

PHONE_RE = re.compile(r"(?:\+7|8|7)[\s\-(]*\d{3}[\s\-)]*\d{3}[\s\-]*\d{2}[\s\-]*\d{2}")

def first_line(t):
    for ln in (t or "").splitlines():
        ln = ln.strip()
        if ln:
            return ln[:120]
    return "Заявка из MAX"

def main():
    try:
        d = json.load(open(RECENT, encoding="utf-8"))
    except Exception as e:
        print("нет recent_zayavki.json:", e); return
    items = d if isinstance(d, list) else d.get("items", [])
    today_start = time.mktime(time.strptime(time.strftime("%Y-%m-%d"), "%Y-%m-%d"))
    upd = 0
    for r in items:
        ts = r.get("ts") or 0
        if not ts or ts < today_start:
            continue
        msg_id = r.get("msg_id")
        if not msg_id:
            continue
        mgr = r.get("manager") or NAMES.get(int(r.get("sender") or 0), "") or ""
        # для старых записей sender нет — пробуем кэш не получится; оставляем пусто
        if not mgr:
            continue
        text = (r.get("text") or "").strip()
        phone = r.get("phone") or ""
        if not phone:
            m = PHONE_RE.search(text)
            phone = m.group(0) if m else ""
        types = [t for t in (r.get("types") or []) if t]
        req = {
            "id": str(msg_id),
            "chat_id": r.get("chat_id") or -73134611118804,
            "object": first_line(text),
            "tech": ", ".join(types) or "—",
            "contact": phone,
            "manager": mgr,
            "text": text,
            "kind": "Заявка",
            "source": "Аркона · MAX",
            "createdAt": int(ts * 1000),
        }
        body = json.dumps(req).encode("utf-8")
        rq = urllib.request.Request(f"{PLATFORM}/ingest/request?token={TOKEN}",
                                    data=body, headers={"Content-Type": "application/json"})
        try:
            urllib.request.urlopen(rq, timeout=8).read()
            upd += 1
        except Exception as e:
            print("err:", e)
    print(f"обновлено заявок с именем: {upd}")

if __name__ == "__main__":
    main()
