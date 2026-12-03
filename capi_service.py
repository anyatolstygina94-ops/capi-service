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
Номера телефонов не сохраняются и не пишутся в логи.
"""
import hashlib
import json
import os
import re
import sqlite3
import time

import requests
from flask import Flask, jsonify, request

app = Flask(__name__)

DRY_RUN = os.getenv("DRY_RUN", "1") == "1"
META_TOKEN = os.getenv("META_TOKEN", "")
SERVICE_KEY = os.getenv("SERVICE_KEY", "")
API_VERSION = os.getenv("API_VERSION", "v22.0")
TEST_EVENT_CODE = os.getenv("TEST_EVENT_CODE", "")
ROUTES = json.loads(os.getenv("ROUTES", "{}"))

# Входящий вебхук Bitrix (Разработчикам -> Другое -> Входящий вебхук, право CRM на чтение).
# Нужен, когда робот шлёт только document_id без телефона. Вид: https://портал.bitrix24.ru/rest/<user>/<код>/
BITRIX_WEBHOOK = os.getenv("BITRIX_WEBHOOK", "")

ALLOWED_EVENTS = {"LeadSubmitted", "QualifiedLead", "Purchase"}

# Защита от дублей. Отдельно для режимов dry и live, чтобы пробный прогон
# не "съел" события, которые потом должны уйти по-настоящему.
db = sqlite3.connect(os.getenv("DB_PATH", "sent_events.db"), check_same_thread=False)
db.execute(
    "CREATE TABLE IF NOT EXISTS sent (event_id TEXT, mode TEXT, ts INTEGER, PRIMARY KEY (event_id, mode))"
)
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


def fetch_bitrix_phone(kind, entity_id):
    """Телефон из карточки лида; для сделки берём телефон привязанного контакта."""
    if not BITRIX_WEBHOOK:
        raise ValueError("BITRIX_WEBHOOK не задан, а телефон в запросе не пришёл")
    if kind == "LEAD":
        item = bitrix_call("crm.lead.get", id=entity_id)
    else:
        item = bitrix_call("crm.deal.get", id=entity_id)
        if item.get("CONTACT_ID"):
            item = bitrix_call("crm.contact.get", id=item["CONTACT_ID"])
    phones = item.get("PHONE") or []
    if not phones:
        raise ValueError("в карточке нет телефона")
    return phones[0].get("VALUE", "")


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
    return jsonify(status="ok", dry_run=DRY_RUN, routes=len(ROUTES))


@app.post("/event")
def event():
    # Bitrix-роботы часто шлют форму (а не JSON) и не умеют свои заголовки,
    # поэтому ключ принимаем в заголовке X-Service-Key ИЛИ в параметре ?key=
    given = request.headers.get("X-Service-Key") or request.args.get("key", "")
    if SERVICE_KEY and given != SERVICE_KEY:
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
    if already_sent(event_id):
        return jsonify(status="skipped_duplicate", event_id=event_id)

    try:
        route = pick_route(body.get("business_phone", ""))
        phone_hash = None
        if not ctwa_clid:
            phone = body.get("phone", "")
            if not phone and bx:
                phone = fetch_bitrix_phone(*bx)
            phone_hash = hash_phone(phone)
    except ValueError as e:
        return jsonify(error=str(e)), 400
    except requests.RequestException:
        return jsonify(error="не удалось получить карточку из Bitrix"), 502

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
