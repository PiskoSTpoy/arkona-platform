# -*- coding: utf-8 -*-
"""
ARKONA — бэкенд платформы незакрытых заявок.

Один процесс на aiohttp:
  • отдаёт дашборд (index.html) по http://<host>:<port>/
  • WebSocket /ws — пушит заявки в браузеры в реальном времени
  • REST-ingest — принимает заявки и закрытия от max_listener (личный аккаунт MAX)
  • очередь команд — закрытие с дашборда → бот ставит реакцию ✓ в чате MAX

Запуск:
    python server.py                 # порт 8090, токен 'arkona'
    PLATFORM_PORT=8090 PLATFORM_TOKEN=secret python server.py

Хранилище — store.json (переживает перезапуск). Внешних БД не нужно.
"""
import os, json, time, asyncio, weakref
from aiohttp import web, WSMsgType

BASE        = os.path.dirname(os.path.abspath(__file__))
STORE_PATH  = os.path.join(BASE, "store.json")
INDEX_PATH  = os.path.join(BASE, "index.html")
PORT        = int(os.environ.get("PLATFORM_PORT", "8090"))
TOKEN       = os.environ.get("PLATFORM_TOKEN", "arkona")

KEEP_CLOSED_HOURS = 12      # сколько часов держать закрытые заявки в ленте
MAX_ITEMS         = 600     # верхний предел записей в хранилище

def now_ms() -> int:
    return int(time.time() * 1000)


def day_str(ts_ms=None) -> str:
    """Локальная дата YYYY-MM-DD для метки времени (или сейчас)."""
    t = (ts_ms / 1000) if ts_ms else time.time()
    return time.strftime("%Y-%m-%d", time.localtime(t))


import re as _re
_WS = _re.compile(r"\s+")
def _dup_key(req: dict) -> str:
    """Ключ дедупа: нормализованный текст заявки (+ телефон, если есть в тексте).
    Не зависит от регистра и лишних пробелов/переносов."""
    t = (req.get("text") or "").strip().lower()
    if len(t) < 15:
        # слишком короткий текст — не дедупим (иначе схлопнём случайно разные)
        return ""
    return _WS.sub(" ", t)


class Store:
    """Заявки в памяти + персист в store.json. Плюс очередь команд боту."""
    def __init__(self):
        self.reqs = {}              # id(str) -> dict
        self.commands = []          # [{action:'react', chat_id, message_id, reaction}]
        self._dirty = False
        self._load()

    def _load(self):
        try:
            with open(STORE_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            for r in data.get("reqs", []):
                self.reqs[str(r["id"])] = r
            self.commands = data.get("commands", [])
        except Exception:
            pass
        self._prune()

    def save(self):
        try:
            tmp = STORE_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"reqs": list(self.reqs.values()), "commands": self.commands},
                          f, ensure_ascii=False, indent=1)
            os.replace(tmp, STORE_PATH)
        except Exception as e:
            print("[store] save error:", e, flush=True)

    def _prune(self):
        cutoff = now_ms() - KEEP_CLOSED_HOURS * 3600 * 1000
        drop = [k for k, r in self.reqs.items() if r.get("closed") and (r.get("closedAt") or 0) < cutoff]
        for k in drop:
            self.reqs.pop(k, None)
        if len(self.reqs) > MAX_ITEMS:
            # оставляем самые свежие
            keep = sorted(self.reqs.values(), key=lambda r: r.get("createdAt", 0), reverse=True)[:MAX_ITEMS]
            self.reqs = {str(r["id"]): r for r in keep}

    def snapshot(self):
        self._prune()
        return sorted(self.reqs.values(), key=lambda r: r.get("createdAt", 0))

    def upsert(self, req: dict):
        """Добавить/обновить заявку. Возвращает (req, is_new).
        Дедуп: менеджер часто выкладывает одну заявку 2-3 раза (чтобы бот повторно
        разослал). Все они прилетают с РАЗНЫМ msg_id → на доске дубли, статистика
        врёт. Схлопываем по нормализованному тексту: если такая же открытая уже
        есть — обновляем её алиасы, а на доске остаётся ОДНА карточка."""
        rid = str(req["id"])
        existing = self.reqs.get(rid)
        if existing:
            existing.update({k: v for k, v in req.items() if k not in ("closed", "closedAt", "closedBy", "closedByName")})
            self.save()
            return existing, False

        key = _dup_key(req)
        if key:
            # ищем ОТКРЫТУЮ заявку сегодня с таким же текстом
            today = day_str()
            for r in self.reqs.values():
                if r.get("closed"): continue
                if day_str(r.get("createdAt") or now_ms()) != today: continue
                if _dup_key(r) == key:
                    # это дубль — запоминаем алиасный id (реакция может прийти на любой)
                    aliases = r.setdefault("aliasIds", [])
                    if rid not in aliases and rid != str(r["id"]):
                        aliases.append(rid)
                    # не меняем createdAt/manager — оставляем от ПЕРВОЙ отправки
                    self.save()
                    return r, False

        req.setdefault("createdAt", now_ms())
        req.setdefault("closed", False)
        req.setdefault("closedAt", None)
        req.setdefault("closedBy", None)
        self.reqs[rid] = req
        self._prune()
        self.save()
        return req, True

    def find_by_any_id(self, rid: str):
        """Поиск заявки по её id ИЛИ по любому из aliasIds (для закрытия по
        реакции на дубль-сообщение)."""
        rid = str(rid)
        r = self.reqs.get(rid)
        if r: return r
        for x in self.reqs.values():
            if rid in (x.get("aliasIds") or []):
                return x
        return None

    def close(self, rid: str, by: str = "reaction", by_name: str = ""):
        r = self.find_by_any_id(rid)
        if not r or r.get("closed"):
            return None
        r["closed"] = True
        r["closedAt"] = now_ms()
        r["closedBy"] = by
        r["closedByName"] = (by_name or "").strip()
        self.save()
        return r

    def cancel(self, rid: str, by_name: str = ""):
        """Заказчик отменил — заявка не считается закрытой в статистике."""
        r = self.find_by_any_id(rid)
        if not r or r.get("closed"):
            return None
        r["closed"] = True
        r["closedAt"] = now_ms()
        r["closedBy"] = "cancel"          # отдельный тип — не идёт в «кто закрыл»/«время закрытия»
        r["closedByName"] = (by_name or "").strip()
        self.save()
        return r

    def open_ids_by_chat(self):
        """{chat_id: [message_id, ...]} по открытым заявкам — для опроса реакций.
        Включаем и aliasIds (дубли того же сообщения) — реакция на любой закроет."""
        out = {}
        for r in self.reqs.values():
            if r.get("closed"):
                continue
            cid = r.get("chat_id")
            if cid is None:
                continue
            ids = [str(r["id"])] + [str(x) for x in (r.get("aliasIds") or [])]
            out.setdefault(int(cid), []).extend(ids)
        return out

    def snapshot_today_to_history(self):
        """Сохранить снапшот СЕГОДНЯШНЕГО дня в history/<день>.json.
        Вызывается периодически (каждые ~5 мин) чтобы данные не потерялись
        при аварии до полуночи, и на переходе дня."""
        today = day_str()
        todays = [r for r in self.reqs.values()
                  if day_str(r.get("createdAt") or now_ms()) == today]
        if not todays:
            return
        hdir = os.path.join(BASE, "history")
        os.makedirs(hdir, exist_ok=True)
        fp = os.path.join(hdir, f"{today}.json")
        try:
            tmp = fp + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"day": today, "reqs": todays, "savedAt": now_ms()},
                          f, ensure_ascii=False, indent=1)
            os.replace(tmp, fp)
        except Exception as e:
            print("[history] snapshot error:", e, flush=True)

    def prune_old_days(self):
        """Ежедневный сброс: убрать с доски заявки прошлых дней.
        Перед удалением сохраняем снапшот дня в history/<день>.json, чтобы
        можно было смотреть отчёты за прошлые дни."""
        today = day_str()
        by_day = {}
        drop = []
        for k, r in self.reqs.items():
            d = day_str(r.get("createdAt") or now_ms())
            if d != today:
                by_day.setdefault(d, []).append(r)
                drop.append(k)
        # сохраняем снапшоты
        if by_day:
            hdir = os.path.join(BASE, "history")
            os.makedirs(hdir, exist_ok=True)
            for d, rs in by_day.items():
                fp = os.path.join(hdir, f"{d}.json")
                prev = []
                try:
                    with open(fp, "r", encoding="utf-8") as f:
                        prev = json.load(f).get("reqs", [])
                except Exception:
                    prev = []
                # слияние по id (перезапуск в тот же день не потеряет данные)
                merged = {str(r["id"]): r for r in prev}
                for r in rs:
                    merged[str(r["id"])] = r
                try:
                    with open(fp, "w", encoding="utf-8") as f:
                        json.dump({"day": d, "reqs": list(merged.values())}, f, ensure_ascii=False, indent=1)
                except Exception as e:
                    print("[history] save error:", e, flush=True)
        for k in drop:
            self.reqs.pop(k, None)
        if drop:
            self.save()
        return len(drop)

    def load_day(self, day: str):
        """Заявки за указанную дату (YYYY-MM-DD). Сегодняшние — из памяти,
        прошлые — из history/<день>.json. Пусто если ничего нет."""
        if day == day_str():
            return [r for r in self.reqs.values()
                    if day_str(r.get("createdAt") or now_ms()) == day]
        fp = os.path.join(BASE, "history", f"{day}.json")
        try:
            with open(fp, "r", encoding="utf-8") as f:
                return json.load(f).get("reqs", [])
        except Exception:
            return []

    def collapse_duplicates(self):
        """Единоразово схлопнуть уже накопившиеся дубли (по тексту, среди сегодняшних).
        Оставляем самую раннюю, остальные удаляем, их id уходят в aliasIds."""
        today = day_str()
        by_key = {}
        for k, r in list(self.reqs.items()):
            if r.get("closed"): continue
            if day_str(r.get("createdAt") or now_ms()) != today: continue
            key = _dup_key(r)
            if not key: continue
            by_key.setdefault(key, []).append((r.get("createdAt") or now_ms(), k))
        removed = 0
        for key, lst in by_key.items():
            if len(lst) < 2: continue
            lst.sort()  # ранняя первой
            keep_id = lst[0][1]
            keep = self.reqs[keep_id]
            aliases = keep.setdefault("aliasIds", [])
            for _ts, dup_id in lst[1:]:
                if dup_id not in aliases and dup_id != keep_id:
                    aliases.append(dup_id)
                self.reqs.pop(dup_id, None)
                removed += 1
        if removed:
            self.save()
        return removed

    def history_days(self):
        """Список дней с историей (для селектора в UI)."""
        hdir = os.path.join(BASE, "history")
        if not os.path.isdir(hdir):
            return []
        return sorted([f[:-5] for f in os.listdir(hdir) if f.endswith(".json")], reverse=True)

    def push_command(self, cmd: dict):
        self.commands.append(cmd)
        self.save()

    def drain_commands(self):
        cmds = self.commands
        self.commands = []
        if cmds:
            self.save()
        return cmds


store = Store()
WS = weakref.WeakSet()   # активные браузерные сокеты


async def broadcast(payload: dict):
    dead = []
    data = json.dumps(payload, ensure_ascii=False)
    for ws in list(WS):
        try:
            await ws.send_str(data)
        except Exception:
            dead.append(ws)
    for ws in dead:
        WS.discard(ws)


# ----------------------------- HTTP / WS --------------------------------------
async def index(request):
    if os.path.exists(INDEX_PATH):
        # no-cache, чтобы F5 всегда давал свежую версию (а не старый код из кэша)
        return web.FileResponse(INDEX_PATH, headers={"Cache-Control": "no-cache, no-store, must-revalidate"})
    return web.Response(text="index.html не найден рядом с server.py", status=404)


async def close_sound(request):
    p = os.path.join(BASE, "close.mp3")
    if os.path.exists(p):
        return web.FileResponse(p)
    return web.Response(status=404)


async def ws_handler(request):
    ws = web.WebSocketResponse(heartbeat=30)
    await ws.prepare(request)
    WS.add(ws)
    await ws.send_str(json.dumps({"type": "snapshot", "reqs": store.snapshot()}, ensure_ascii=False))
    try:
        async for msg in ws:
            if msg.type == WSMsgType.TEXT:
                try:
                    m = json.loads(msg.data)
                except Exception:
                    continue
                if m.get("type") == "close":
                    r = store.close(str(m.get("id")), by="manual", by_name=m.get("by_name", ""))
                    if r:
                        await broadcast({"type": "closed", "id": r["id"], "by": "manual", "by_name": r.get("closedByName","")})
                        # попросить бота поставить реакцию ✓ в чате MAX
                        if r.get("chat_id") is not None:
                            store.push_command({"action": "react", "chat_id": r["chat_id"],
                                                "message_id": str(r["id"]), "reaction": "✅"})
            elif msg.type == WSMsgType.ERROR:
                break
    finally:
        WS.discard(ws)
    return ws


def check_token(request):
    tok = request.query.get("token") or request.headers.get("X-Token")
    return tok == TOKEN


async def ingest_request(request):
    if not check_token(request):
        return web.json_response({"error": "forbidden"}, status=403)
    try:
        body = await request.json()
    except Exception:
        return web.json_response({"error": "bad json"}, status=400)
    if "id" not in body:
        return web.json_response({"error": "id required"}, status=400)
    req, is_new = store.upsert(body)
    if is_new:
        await broadcast({"type": "new", "req": req})
    return web.json_response({"ok": True, "new": is_new})


async def ingest_close(request):
    if not check_token(request):
        return web.json_response({"error": "forbidden"}, status=403)
    try:
        body = await request.json()
    except Exception:
        return web.json_response({"error": "bad json"}, status=400)
    rid = str(body.get("id"))
    by = body.get("by", "reaction")
    r = store.close(rid, by=by, by_name=body.get("by_name", ""))
    if r:
        await broadcast({"type": "closed", "id": r["id"], "by": by, "by_name": r.get("closedByName","")})
    return web.json_response({"ok": bool(r)})


async def ingest_commands(request):
    """Листенер забирает отсюда команды (react-back) и открытые заявки для опроса реакций."""
    if not check_token(request):
        return web.json_response({"error": "forbidden"}, status=403)
    return web.json_response({
        "commands": store.drain_commands(),
        "open": store.open_ids_by_chat(),
    })


async def api_requests(request):
    return web.json_response({"reqs": store.snapshot()})


async def api_close(request):
    """Закрытие с дашборда по обычному HTTP (когда WebSocket недоступен через туннель)."""
    try:
        body = await request.json()
    except Exception:
        return web.json_response({"error": "bad json"}, status=400)
    r = store.close(str(body.get("id")), by="manual", by_name=body.get("by_name", ""))
    if r:
        await broadcast({"type": "closed", "id": r["id"], "by": "manual", "by_name": r.get("closedByName","")})
        if r.get("chat_id") is not None:
            store.push_command({"action": "react", "chat_id": r["chat_id"],
                                "message_id": str(r["id"]), "reaction": "✅"})
    return web.json_response({"ok": bool(r)})


async def api_cancel(request):
    """Отмена заявки (заказчик передумал). НЕ идёт в статистику «закрытых»."""
    try:
        body = await request.json()
    except Exception:
        return web.json_response({"error": "bad json"}, status=400)
    r = store.cancel(str(body.get("id")), by_name=body.get("by_name", ""))
    if r:
        await broadcast({"type": "closed", "id": r["id"], "by": "cancel", "by_name": r.get("closedByName","")})
    return web.json_response({"ok": bool(r)})


async def api_day(request):
    """Заявки за указанную дату — для отчёта «вчера / позавчера»."""
    day = request.query.get("day") or day_str()
    return web.json_response({"day": day, "reqs": store.load_day(day),
                              "history": store.history_days()})


def _iso_days(from_iso, to_iso):
    """Список дат YYYY-MM-DD от from_iso до to_iso включительно."""
    from datetime import date, timedelta
    y1, m1, d1 = [int(x) for x in from_iso.split("-")]
    y2, m2, d2 = [int(x) for x in to_iso.split("-")]
    a, b = date(y1, m1, d1), date(y2, m2, d2)
    if b < a:
        a, b = b, a
    out, cur = [], a
    while cur <= b:
        out.append(cur.isoformat())
        cur += timedelta(days=1)
    return out


async def api_range(request):
    """Заявки за диапазон дат для больших отчётов (неделя/месяц/сравнение)."""
    to = request.query.get("to") or day_str()
    frm = request.query.get("from") or to
    try:
        days = _iso_days(frm, to)
    except Exception:
        return web.json_response({"error": "bad dates"}, status=400)
    # ограничим 92 днями (примерно 3 месяца) чтоб не грузить всё сразу
    if len(days) > 92:
        days = days[-92:]
    all_reqs = []
    for d in days:
        all_reqs.extend(store.load_day(d))
    return web.json_response({"from": days[0], "to": days[-1],
                              "days": days, "reqs": all_reqs,
                              "history": store.history_days()})


async def healthz(request):
    snap = store.snapshot()
    openn = sum(1 for r in snap if not r.get("closed"))
    return web.json_response({"ok": True, "open": openn, "total": len(snap), "clients": len(WS)})


async def _daily_reset_loop(app):
    """Раз в минуту проверяет смену дня: заявки прошлых дней убираются с доски
    (ежедневный сброс). Если что-то убрали — рассылаем свежий снимок."""
    while True:
        try:
            if store.prune_old_days():
                await broadcast({"type": "snapshot", "reqs": store.snapshot()})
        except Exception as e:
            print("[daily-reset] err:", e, flush=True)
        await asyncio.sleep(60)


async def _history_snapshot_loop(app):
    """Периодически (каждые 5 минут) сохранять снапшот сегодняшних заявок в
    history/<день>.json. Гарантия того, что данные не пропадут при аварии
    сервера/машины ДО полуночи. Файл создаётся атомарно (tmp→replace)."""
    while True:
        await asyncio.sleep(300)   # 5 минут
        try:
            store.snapshot_today_to_history()
        except Exception as e:
            print("[history-snap] err:", e, flush=True)


async def _on_startup(app):
    store.prune_old_days()  # сразу подчистить при старте
    n = store.collapse_duplicates()
    if n:
        print(f"[dedup] схлопнуто дублей при старте: {n}", flush=True)
    # первый снапшот текущего дня сразу — потом каждые 5 минут
    try: store.snapshot_today_to_history()
    except Exception: pass
    app["reset_task"] = asyncio.create_task(_daily_reset_loop(app))
    app["snap_task"] = asyncio.create_task(_history_snapshot_loop(app))


async def _on_cleanup(app):
    for k in ("reset_task", "snap_task"):
        t = app.get(k)
        if t: t.cancel()
    # финальный снапшот — на случай штатного stop
    try: store.snapshot_today_to_history()
    except Exception: pass


@web.middleware
async def cors_mw(request, handler):
    """Разрешаем доступ к API с другого домена (страница на Netlify → бэкенд тут)."""
    if request.method == "OPTIONS":
        resp = web.Response(status=204)
    else:
        try:
            resp = await handler(request)
        except web.HTTPException as e:
            resp = e
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type, X-Token"
    return resp


def make_app():
    app = web.Application(middlewares=[cors_mw])
    app.router.add_get("/", index)
    app.router.add_get("/close.mp3", close_sound)
    app.router.add_get("/ws", ws_handler)
    app.router.add_post("/ingest/request", ingest_request)
    app.router.add_post("/ingest/close", ingest_close)
    app.router.add_get("/ingest/commands", ingest_commands)
    app.router.add_get("/api/requests", api_requests)
    app.router.add_post("/api/close", api_close)
    app.router.add_post("/api/cancel", api_cancel)
    app.router.add_get("/api/day", api_day)
    app.router.add_get("/api/range", api_range)
    app.router.add_get("/healthz", healthz)
    app.on_startup.append(_on_startup)
    app.on_cleanup.append(_on_cleanup)
    return app


if __name__ == "__main__":
    print(f"[arkona-platform] http://0.0.0.0:{PORT}  token={'set' if TOKEN!='arkona' else 'arkona(default)'}", flush=True)
    web.run_app(make_app(), host="0.0.0.0", port=PORT, print=None)
