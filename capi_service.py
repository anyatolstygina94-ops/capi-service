"""
Промежуточный сервис: Bitrix -> (хэш телефона) -> Meta Conversions API.

Запуск:
    pip install flask requests
    python capi_service.py        # для боя: gunicorn -w 1 -b 127.0.0.1:8080 capi_service:app

DRY_RUN=1 (по умолчанию): ничего в Meta не отправляется, сервис показывает собранный запрос.

Переменные окружения (секреты хранить только здесь, не в коде):
    DRY_RUN=1|0
    META_TOKEN=...        токен System User (когда будет выдан доступ)
    SERVICE_KEY=...       общий секрет, Bitrix шлёт его в заголовке X-Service-Key
    API_VERSION=v22.0     проверить актуальную версию в документации Meta
    TEST_EVENT_CODE=...   код из Events Manager -> Test Events (только для теста)
    BITRIX_WEBHOOK=...    входящий вебхук Bitrix (право CRM на чтение), если робот шлёт только document_id
    CTWA_FIELD=...        код поля лида с ctwa_clid (UF_CRM_...), его заполняет Edna
    REQUIRE_CTWA=1|0      1 = без ctwa_clid событие не отправляется (статус skipped_no_ctwa_clid)
    WA_VERIFY_TOKEN=...   любая случайная строка для подтверждения вебхука WhatsApp в приложении Meta
    META_APP_SECRET=...   секрет приложения Meta (Настройки -> Основное), для проверки подписи вебхука;
                          несколько приложений можно перечислить через запятую
    CTWA_TTL_DAYS=7       сколько дней хранить ctwa_clid (окно атрибуции Meta)
    ROUTES=...            JSON: какой номер клиники -> какой WABA и dataset (см. ниже)
                          необязательное поле token_env в маршруте: имя переменной с отдельным токеном
                          (например "token_env": "META_TOKEN_776"); без него берётся META_TOKEN

Пример ROUTES (ключ = номер клиники, на который пишут пациенты, только цифры):
    {"77018682876": {"waba_id": "5044558199204070", "dataset_id": "<ID>", "page_id": "109113175418807"},
     "77765142022": {"waba_id": "1533473234953218", "dataset_id": "3315318705342029", "page_id": "109113175418807"}}

Запрос от Bitrix (POST /event, JSON):
    event_name     LeadSubmitted | QualifiedLead | Purchase          (обязательно)
    entity_id      id лида или сделки                                (обязательно)
    phone          телефон пациента, любой формат                    (обязательно, если нет ctwa_clid)
    business_phone номер клиники, на который писал пациент           (обязателен, если в ROUTES больше одного номера)
    Либо родной запрос робота Bitrix: document_id[2]=LEAD_123 (телефон сервис берёт из Bitrix
    через BITRIX_WEBHOOK; event_name и business_phone задаются в адресе робота).
    ctwa_clid      идентификатор клика, если когда-нибудь появится   (необязательно)
    event_time     unix-время в секундах                             (необязательно)

Вебхук WhatsApp (GET/POST /wa-webhook): приложение Meta, подписанное на WABA, присылает входящие
сообщения. Если сообщение пришло с рекламы Click-to-WhatsApp, в нём есть referral.ctwa_clid.
Сервис сохраняет только пару (SHA-256 телефона, WABA) -> ctwa_clid на CTWA_TTL_DAYS дней и
подставляет его в событие из Bitrix. Тексты сообщений не сохраняются и не логируются.
Порядок источников ctwa_clid: запрос -> поле лида CTWA_FIELD -> сохранённый из вебхука.

Номера телефонов в открытом виде не сохраняются и не пишутся в логи.
"""
import hashlib
import hmac
import json
import logging
import os
import re
import sqlite3
import time

import requests
from flask import Flask, g, jsonify, request

app = Flask(__name__)
# Лог в stderr (без буферизации), чтобы строки были видны в логах Coolify. Телефоны не пишем.
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("capi")

DRY_RUN = os.getenv("DRY_RUN", "1") == "1"
META_TOKEN = os.getenv("META_TOKEN", "")
SERVICE_KEY = os.getenv("SERVICE_KEY", "")
API_VERSION = os.getenv("API_VERSION", "v22.0")
TEST_EVENT_CODE = os.getenv("TEST_EVENT_CODE", "")
ROUTES = json.loads(os.getenv("ROUTES", "{}"))

# Входящий вебхук Bitrix (Разработчикам -> Другое -> Входящий вебхук, право CRM на чтение).
# Нужен, когда робот шлёт только document_id без телефона. Вид: https://портал.bitrix24.ru/rest/<user>/<код>/
BITRIX_WEBHOOK = os.getenv("BITRIX_WEBHOOK", "")
# Код пользовательского поля лида, куда Edna пишет ctwa_clid (например UF_CRM_1796356834379)
CTWA_FIELD = os.getenv("CTWA_FIELD", "")
# REQUIRE_CTWA=1: события без ctwa_clid не отправлять (по хэшу телефона Meta их не сопоставляет)
REQUIRE_CTWA = os.getenv("REQUIRE_CTWA", "0") == "1"
WA_VERIFY_TOKEN = os.getenv("WA_VERIFY_TOKEN", "")
META_APP_SECRETS = [s.strip() for s in os.getenv("META_APP_SECRET", "").split(",") if s.strip()]
CTWA_TTL = int(float(os.getenv("CTWA_TTL_DAYS", "7")) * 86400)

ALLOWED_EVENTS = {"LeadSubmitted", "QualifiedLead", "Purchase"}

# Защита от дублей. Отдельно для режимов dry и live, чтобы пробный прогон
# не "съел" события, которые потом должны уйти по-настоящему.
db = sqlite3.connect(os.getenv("DB_PATH", "sent_events.db"), check_same_thread=False)
db.execute(
    "CREATE TABLE IF NOT EXISTS sent (event_id TEXT, mode TEXT, ts INTEGER, PRIMARY KEY (event_id, mode))"
)
# ctwa_clid из вебхука WhatsApp: ключ = хэш телефона + WABA, телефон в открытом виде не храним
db.execute(
    "CREATE TABLE IF NOT EXISTS ctwa (phone_hash TEXT, waba_id TEXT, ctwa_clid TEXT, source_id TEXT,"
    " ts INTEGER, PRIMARY KEY (phone_hash, waba_id))"
)
db.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)")
# журнал последних событий для /recent (без телефонов)
db.execute("CREATE TABLE IF NOT EXISTS event_log (ts INTEGER, event_id TEXT, status TEXT, http INTEGER,"
           " dataset TEXT, ctwa INTEGER, detail TEXT)")
db.commit()
MODE = "dry" if DRY_RUN else "live"


def digits_only(raw: str) -> str:
    return re.sub(r"\D", "", raw or "")


def normalize_phone(raw: str) -> str:
    """Любой формат -> 77011234567 (только цифры, начинается с 7)."""
    d = digits_only(raw)
    if len(d) == 11 and d.startswith("8"):
        d = "7" + d[1:]
    if len(d) == 10:
        d = "7" + d
    if not (len(d) == 11 and d.startswith("7")):
        raise ValueError("телефон не похож на номер +7")
    return d


def hash_phone(raw: str) -> str:
    return hashlib.sha256(normalize_phone(raw).encode()).hexdigest()


def pick_route(business_phone: str):
    if not ROUTES:
        raise ValueError("ROUTES не настроен")
    if business_phone:
        key = digits_only(business_phone)
        if len(key) == 11 and key.startswith("8"):
            key = "7" + key[1:]
        if key not in ROUTES:
            raise ValueError("номер клиники не найден в ROUTES")
        return ROUTES[key]
    if len(ROUTES) == 1:
        return next(iter(ROUTES.values()))
    raise ValueError("нужен business_phone: в ROUTES несколько номеров")


def route_token(route) -> str:
    """Токен маршрута: если в ROUTES указан token_env (имя переменной окружения), берём его,
    иначе общий META_TOKEN. Нужно, когда номера лежат в разных бизнес-портфолио."""
    name = route.get("token_env")
    return os.getenv(name, "") if name else META_TOKEN


def bitrix_entity(body):
    """Родной формат робота Bitrix: document_id[2] = LEAD_123 или DEAL_123."""
    raw = body.get("document_id[2]")
    if raw is None:
        doc = body.get("document_id")
        if isinstance(doc, list) and doc:
            raw = doc[-1]
        elif isinstance(doc, str):
            raw = doc
    m = re.match(r"^(LEAD|DEAL)_(\d+)$", str(raw or "").strip())
    return (m.group(1), m.group(2)) if m else None


def bitrix_call(method, **params):
    base = BITRIX_WEBHOOK.rstrip("/")
    r = requests.get(f"{base}/{method}.json", params=params, timeout=15)
    r.raise_for_status()
    return r.json().get("result") or {}


def first_phone(item):
    phones = item.get("PHONE") or []
    return phones[0].get("VALUE", "") if phones else ""


def fetch_bitrix_data(kind, entity_id):
    """(телефон, ctwa_clid) из Bitrix. Для сделки: телефон из контакта (или лида),
    ctwa_clid из поля сделки, а если там пусто, из исходного лида."""
    if not BITRIX_WEBHOOK:
        raise ValueError("BITRIX_WEBHOOK не задан, а данных в запросе нет")
    if kind == "LEAD":
        lead = bitrix_call("crm.lead.get", id=entity_id)
        return first_phone(lead), (lead.get(CTWA_FIELD) if CTWA_FIELD else "") or ""
    deal = bitrix_call("crm.deal.get", id=entity_id)
    lead = bitrix_call("crm.lead.get", id=deal["LEAD_ID"]) if deal.get("LEAD_ID") else {}
    contact = bitrix_call("crm.contact.get", id=deal["CONTACT_ID"]) if deal.get("CONTACT_ID") else {}
    phone = first_phone(contact) or first_phone(lead)
    ctwa = ""
    if CTWA_FIELD:
        ctwa = deal.get(CTWA_FIELD) or lead.get(CTWA_FIELD) or ""
    return phone, ctwa


def kv_get(k, default=None):
    row = db.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
    return row[0] if row else default


def kv_set(k, v):
    db.execute("INSERT OR REPLACE INTO kv VALUES (?, ?)", (k, str(v)))


def store_ctwa(phone, waba_id, ctwa_clid, source_id=""):
    now = int(time.time())
    db.execute("INSERT OR REPLACE INTO ctwa VALUES (?, ?, ?, ?, ?)",
               (hash_phone(phone), waba_id, ctwa_clid, source_id, now))
    db.execute("DELETE FROM ctwa WHERE ts < ?", (now - CTWA_TTL,))


def lookup_ctwa(phone):
    """Последний ctwa_clid этого клиента за окно CTWA_TTL_DAYS по всем WABA.
    Возвращает (ctwa_clid, waba_id) или None: по WABA потом выбираем маршрут (номер клиники)."""
    try:
        h = hash_phone(phone)
    except ValueError:
        return None
    row = db.execute("SELECT ctwa_clid, waba_id FROM ctwa WHERE phone_hash=? AND ts>=? ORDER BY ts DESC LIMIT 1",
                     (h, int(time.time()) - CTWA_TTL)).fetchone()
    return (row[0], row[1]) if row else None


def route_for_waba(waba_id):
    for r in ROUTES.values():
        if str(r.get("waba_id")) == str(waba_id):
            return r
    return None


def valid_signature(raw: bytes, header: str) -> bool:
    """Подпись Meta: X-Hub-Signature-256 = sha256=HMAC(app_secret, тело)."""
    for secret in META_APP_SECRETS:
        expected = "sha256=" + hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
        if hmac.compare_digest(header or "", expected):
            return True
    return False


def record(event_id, status, http, dataset, ctwa, detail=""):
    db.execute("INSERT INTO event_log VALUES (?, ?, ?, ?, ?, ?, ?)",
               (int(time.time()), event_id, status, http, dataset, 1 if ctwa else 0, detail[:300]))
    db.execute("DELETE FROM event_log WHERE rowid NOT IN (SELECT rowid FROM event_log ORDER BY rowid DESC LIMIT 1000)")
    db.commit()
    log.info("event %s status=%s http=%s dataset=%s ctwa=%s %s", event_id, status, http, dataset,
             "yes" if ctwa else "no", detail[:300])


def key_ok():
    given = request.headers.get("X-Service-Key") or request.args.get("key", "")
    return not SERVICE_KEY or hmac.compare_digest(given, SERVICE_KEY)


def already_sent(event_id: str) -> bool:
    return db.execute("SELECT 1 FROM sent WHERE event_id=? AND mode=?", (event_id, MODE)).fetchone() is not None


def mark_sent(event_id: str):
    db.execute("INSERT OR IGNORE INTO sent VALUES (?, ?, ?)", (event_id, MODE, int(time.time())))
    db.commit()


def build_payload(event_name, event_id, route, event_time, phone_hash=None, ctwa_clid=None):
    user_data = {"whatsapp_business_account_id": route["waba_id"]}
    if ctwa_clid:
        user_data["ctwa_clid"] = ctwa_clid            # основной способ по документации Meta
    else:
        user_data["page_id"] = route["page_id"]       # запасной способ: хэш телефона
        user_data["ph"] = [phone_hash]
    payload = {
        "data": [{
            "event_name": event_name,
            "event_time": event_time,
            "event_id": event_id,
            "action_source": "business_messaging",
            "messaging_channel": "whatsapp",
            "user_data": user_data,
        }]
    }
    if TEST_EVENT_CODE:
        payload["test_event_code"] = TEST_EVENT_CODE
    return payload


@app.get("/health")
def health():
    ctwa_count = db.execute("SELECT COUNT(*) FROM ctwa WHERE ts>=?", (int(time.time()) - CTWA_TTL,)).fetchone()[0]
    last = kv_get("webhook_last")
    return jsonify(status="ok", dry_run=DRY_RUN, routes=len(ROUTES),
                   webhook_messages=int(kv_get("webhook_messages", 0)),
                   webhook_last=int(last) if last else None,
                   ctwa_stored=ctwa_count)


@app.get("/wa-webhook")
def wa_verify():
    """Подтверждение вебхука при настройке в приложении Meta."""
    if (request.args.get("hub.mode") == "subscribe" and WA_VERIFY_TOKEN
            and hmac.compare_digest(request.args.get("hub.verify_token", ""), WA_VERIFY_TOKEN)):
        return request.args.get("hub.challenge", ""), 200
    return "forbidden", 403


@app.post("/wa-webhook")
def wa_webhook():
    raw = request.get_data()
    if not valid_signature(raw, request.headers.get("X-Hub-Signature-256", "")):
        return "bad signature", 403
    try:
        body = json.loads(raw or b"{}")
    except ValueError:
        return "ok", 200
    now = int(time.time())
    for entry in body.get("entry") or []:
        waba_id = str(entry.get("id", ""))
        for change in entry.get("changes") or []:
            if change.get("field") != "messages":
                continue
            messages = (change.get("value") or {}).get("messages") or []
            if not messages:
                continue  # статусы доставки и прочее
            kv_set("webhook_messages", int(kv_get("webhook_messages", 0)) + len(messages))
            kv_set("webhook_last", now)
            log.info("wa-webhook waba=%s messages=%d with_ctwa=%d", waba_id, len(messages),
                     sum(1 for m in messages if (m.get("referral") or {}).get("ctwa_clid")))
            for m in messages:
                ref = m.get("referral") or {}
                clid = ref.get("ctwa_clid")
                if clid and m.get("from"):
                    try:
                        store_ctwa(m["from"], waba_id, clid, str(ref.get("source_id", "")))
                    except ValueError:
                        pass  # не похоже на номер +7 (например, BSUID) — пропускаем
    db.commit()
    return "ok", 200  # Meta ждёт быстрый 200, иначе повторяет доставку


@app.get("/recent")
def recent():
    """Последние 50 событий: время, event_id, статус, dataset, был ли ctwa_clid. Нужен ключ ?key=."""
    if not key_ok():
        return jsonify(error="forbidden"), 403
    rows = db.execute("SELECT ts, event_id, status, http, dataset, ctwa, detail FROM event_log"
                      " ORDER BY rowid DESC LIMIT 50").fetchall()
    return jsonify(events=[{
        "time": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(ts + 5 * 3600)),  # время Алматы
        "event_id": eid, "status": st, "http": http, "dataset": ds, "ctwa": bool(ct), "detail": dt,
    } for ts, eid, st, http, ds, ct, dt in rows])


@app.post("/event")
def event():
    g.event_id, g.dataset, g.ctwa = None, None, False
    result = handle_event()
    resp, code = result if isinstance(result, tuple) else (result, 200)
    data = resp.get_json(silent=True) or {}
    status = data.get("status") or "error"
    detail = data.get("error") or ""
    if status == "meta_error":
        detail = json.dumps((data.get("meta_response") or {}).get("error", {}), ensure_ascii=False)
    record(g.event_id or "-", status, code, g.dataset, g.ctwa, detail)
    return result


def handle_event():
    # Bitrix-роботы часто шлют форму (а не JSON) и не умеют свои заголовки,
    # поэтому ключ принимаем в заголовке X-Service-Key ИЛИ в параметре ?key=
    if not key_ok():
        return jsonify(error="forbidden"), 403

    body = request.get_json(force=True, silent=True)
    if not isinstance(body, dict):
        body = {**request.form.to_dict(), **request.args.to_dict()}
    event_name = body.get("event_name")
    entity_id = str(body.get("entity_id", "")).strip()
    ctwa_clid = (body.get("ctwa_clid") or "").strip() or None

    # Родной запрос робота Bitrix: только document_id (+auth). Событие и номер клиники
    # задаются в адресе робота (?event_name=...&business_phone=...), телефон берём из Bitrix.
    bx = None if entity_id else bitrix_entity(body)
    if bx:
        entity_id = f"{bx[0]}_{bx[1]}"

    if event_name not in ALLOWED_EVENTS:
        return jsonify(error=f"event_name должен быть из {sorted(ALLOWED_EVENTS)}"), 400
    if not entity_id:
        return jsonify(error="нужен entity_id (id лида или сделки) или document_id от робота Bitrix"), 400

    event_id = f"{entity_id}_{event_name}"
    g.event_id = event_id
    if already_sent(event_id):
        return jsonify(status="skipped_duplicate", event_id=event_id)

    try:
        route, route_err = None, None
        try:
            route = pick_route(body.get("business_phone", ""))
        except ValueError as e:
            route_err = e  # номер клиники может определиться ниже по WABA из вебхука
        phone = body.get("phone", "")
        if bx and not ctwa_clid:
            bx_phone, bx_ctwa = fetch_bitrix_data(*bx)
            ctwa_clid = (str(bx_ctwa).strip() or None) if bx_ctwa else None
            phone = phone or bx_phone
        if not ctwa_clid and phone:
            found = lookup_ctwa(phone)  # сохранённый из вебхука WhatsApp
            if found:
                ctwa_clid = found[0]
                # маршрут берём по WABA, куда реально написал клиент (701 или 776),
                # даже если в адресе робота указан другой номер
                route = route_for_waba(found[1]) or route
        if route:
            g.dataset = route.get("dataset_id")
        if REQUIRE_CTWA and not ctwa_clid:
            # не помечаем как отправленное: если ctwa_clid появится позже, событие уйдёт
            return jsonify(status="skipped_no_ctwa_clid", event_id=event_id)
        if route is None:
            raise route_err or ValueError("не удалось определить номер клиники")
        phone_hash = None if ctwa_clid else hash_phone(phone)
    except ValueError as e:
        return jsonify(error=str(e)), 400
    except requests.RequestException:
        return jsonify(error="не удалось получить карточку из Bitrix"), 502

    g.dataset, g.ctwa = route.get("dataset_id"), bool(ctwa_clid)
    event_time = int(body.get("event_time") or time.time())
    payload = build_payload(event_name, event_id, route, event_time, phone_hash, ctwa_clid)

    if DRY_RUN:
        mark_sent(event_id)
        return jsonify(status="dry_run", would_send_to=f"{API_VERSION}/{route['dataset_id']}/events", would_send=payload)

    url = f"https://graph.facebook.com/{API_VERSION}/{route['dataset_id']}/events"
    token = route_token(route)
    if not token:
        return jsonify(error="нет токена для этого маршрута (META_TOKEN или token_env)"), 500
    r = requests.post(url, params={"access_token": token}, json=payload, timeout=20)
    if r.ok:
        mark_sent(event_id)  # помечаем только после успешной отправки
        return jsonify(status="sent", meta_response=r.json())
    return jsonify(status="meta_error", http=r.status_code, meta_response=r.json()), 502


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080)
