# -*- coding: utf-8 -*-
"""
ARKONA — авто-синк заявок на доску из журнала форвардера.

Каждые N секунд читает recent_zayavki.json (форвардер пишет туда КАЖДУЮ
разосланную заявку #заявка) и заливает свежие на платформу. Идемпотентно:
сервер дедуплицирует по id (rz-<ts>) и НЕ воскрешает закрытые на доске.

Зачем: не зависит от живого push из max_listener (связь pymax флапает) —
доска всегда отражает реальные заявки форвардера. Форвардер НЕ трогаем.

Запуск: python backfill_loop.py   (порт/токен/окно — через env или дефолты)
"""
import os, re, json, time, sys, io, urllib.request

# Вывод в utf-8 (иначе print с кириллицей/стрелкой падает в cp1251 при редиректе в лог)
try:
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding="utf-8", errors="replace")
except Exception:
    pass

PLATFORM = os.environ.get("PLATFORM_URL", "http://127.0.0.1:8090")
TOKEN    = os.environ.get("PLATFORM_TOKEN", "arkona")
RECENT   = os.environ.get("RECENT_PATH", r"C:\Users\kamne\Downloads\forwarder_extracted\recent_zayavki.json")
CHAT_ID  = int(os.environ.get("SOURCE_CHAT_ID", "-73134611118804"))
WINDOW_H = float(os.environ.get("WINDOW_HOURS", "4"))     # заявки за последние N часов
INTERVAL = int(os.environ.get("SYNC_SECONDS", "45"))

PHONE_RE = re.compile(r"(?:\+7|8|7)[\s\-(]*\d{3}[\s\-)]*\d{3}[\s\-]*\d{2}[\s\-]*\d{2}")

def first_line(t):
    for ln in (t or "").splitlines():
        ln = ln.strip()
        if ln:
            return ln[:120]
    return "Заявка из MAX"

# Сообщения-отчёты самого бота («заявка разослана») — НЕ заявки, отсекаем.
_REPORT_MARKERS = (
    "поставлена в рассылку", "в рассылке", "— — —", "whatsapp №",
    "telegram:", "🤖", "✅ заявка", "✅ свободная",
)

def is_bot_report(text):
    t = (text or "").lower()
    return any(m in t for m in _REPORT_MARKERS)

def load_recent():
    try:
        d = json.load(open(RECENT, encoding="utf-8"))
        return d if isinstance(d, list) else d.get("items", [])
    except Exception:
        return []

def push(req):
    body = json.dumps(req).encode("utf-8")
    rq = urllib.request.Request(f"{PLATFORM}/ingest/request?token={TOKEN}",
                                data=body, headers={"Content-Type": "application/json"})
    try:
        return json.loads(urllib.request.urlopen(rq, timeout=8).read())
    except Exception:
        return None

def _start_of_today():
    lt = time.localtime()
    return time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, 0, 0, 0, 0, 0, -1))

def sync_once():
    items = load_recent()
    start_today = _start_of_today()
    pushed = 0
    for r in items:
        ts = r.get("ts") or 0
        # ежедневный сброс: на доску только СЕГОДНЯШНИЕ заявки
        if not ts or ts < start_today:
            continue
        text = (r.get("text") or "").strip()
        if not text or is_bot_report(text):
            continue
        # на доску только заявки с реальным MAX-id (чтобы реакция-галочка их закрывала).
        # старые записи без msg_id (до обновления форвардера) пропускаем.
        if not r.get("msg_id"):
            continue
        types = [t for t in (r.get("types") or []) if t]
        phone = r.get("phone") or ""
        if not phone:
            m = PHONE_RE.search(text)
            phone = m.group(0) if m else ""
        # реальный MAX-id сообщения (если форвардер его сохранил) — нужен для закрытия по реакции
        msg_id = r.get("msg_id")
        rid = str(msg_id) if msg_id else f"rz-{int(ts)}"
        req = {
            "id": rid,
            "chat_id": r.get("chat_id") or CHAT_ID,
            "manager": r.get("manager", ""),
            "object": first_line(text),
            "tech": ", ".join(types) or "—",
            "contact": phone,
            "text": text,
            "kind": "Заявка",
            "source": "Аркона · MAX",
            "createdAt": int(ts * 1000) if ts else None,
        }
        res = push(req)
        if res and res.get("new"):
            pushed += 1
    return pushed

if __name__ == "__main__":
    print(f"[backfill] синк recent_zayavki.json -> {PLATFORM} каждые {INTERVAL}с (окно {WINDOW_H}ч)", flush=True)
    while True:
        try:
            n = sync_once()
            if n:
                print(f"[backfill] добавлено новых заявок: {n}", flush=True)
        except Exception as e:
            print("[backfill] ошибка:", e, flush=True)
        time.sleep(INTERVAL)
