"""
FastAPI бекенд для локального навчального проєкту з трьома NoSQL БД:
- MongoDB (app_db: sensors, rules)
- Redis (device:state, cache:dashboard:analytics)
- ScyllaDB (smart_monitoring.sensor_history)

Варіант: "Система поливу саду"
"""

from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
from typing import Any

from cassandra.cluster import Cluster
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from pymongo import MongoClient
import redis

# Конфігурація підключень
MONGO_URI = "mongodb://localhost:27017"
MONGO_DB_NAME = "app_db"

REDIS_HOST = "localhost"
REDIS_PORT = 6379
REDIS_STATE_KEY = "device:state"
REDIS_CACHE_KEY = "cache:dashboard:analytics"
CACHE_TTL_SECONDS = 60

SCYLLA_HOSTS = ["localhost"]
SCYLLA_PORT = 9042
SCYLLA_KEYSPACE = "smart_monitoring"

DEFAULT_OBJECT_ID = "garden_irrigation_01"
DEFAULT_DEVICE_MAC = "00:15:8d:00:04:5b:2c:91"
BASE_DIR = Path(__file__).resolve().parent


class SensorCreate(BaseModel):
    code: str = Field(..., min_length=1, max_length=64)
    name: str = Field(..., min_length=1, max_length=128)
    unit: str = Field(..., min_length=1, max_length=32)
    specs: dict[str, Any] = Field(default_factory=dict)
    ieee_address: str | None = None
    vendor: str | None = None
    model: str | None = None


class RuleUpdate(BaseModel):
    threshold: float
    operator: str | None = None


class AppClients:
    mongo_client: MongoClient
    mongo_db: Any
    redis_client: redis.Redis
    scylla_cluster: Cluster
    scylla_session: Any
    scylla_insert_stmt: Any


clients = AppClients()


def evaluate_rule(value: float, operator: str, threshold: float) -> bool:
    """Перевіряє, чи спрацьовує правило автоматизації для поточного значення."""
    if operator == "<":
        return value < threshold
    if operator == "<=":
        return value <= threshold
    if operator == ">":
        return value > threshold
    if operator == ">=":
        return value >= threshold
    if operator == "==":
        return value == threshold
    return False


def serialize_doc(doc: dict[str, Any] | None) -> dict[str, Any] | None:
    """Перетворює MongoDB ObjectId у рядок для коректної серіалізації в JSON."""
    if doc is None:
        return None
    result = dict(doc)
    if "_id" in result:
        result["_id"] = str(result["_id"])
    return result


def get_active_rule() -> dict[str, Any]:
    """Отримує поточне правило тригера з MongoDB."""
    rule = clients.mongo_db["rules"].find_one({})
    if not rule:
        raise HTTPException(
            status_code=404,
            detail="Правило автоматизації не знайдено в MongoDB. Спочатку запустіть seed_data.py.",
        )
    return rule


def compute_actuator_status(metric_value: float, rule: dict[str, Any]) -> str:
    """Повертає цільовий стан виконавчого пристрою на основі правила."""
    triggered = evaluate_rule(
        metric_value,
        str(rule.get("operator", "<")),
        float(rule["threshold"]),
    )
    return str(rule.get("active_state", "ACTIVE")) if triggered else str(rule.get("normal_state", "NORMAL"))


@asynccontextmanager
async def lifespan(_app: FastAPI):
    # Ініціалізація клієнтів MongoDB, Redis та ScyllaDB
    clients.mongo_client = MongoClient(MONGO_URI)
    clients.mongo_db = clients.mongo_client[MONGO_DB_NAME]

    clients.redis_client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
    )

    clients.scylla_cluster = Cluster(SCYLLA_HOSTS, port=SCYLLA_PORT)
    clients.scylla_session = clients.scylla_cluster.connect(SCYLLA_KEYSPACE)
    clients.scylla_insert_stmt = clients.scylla_session.prepare(
        """
        INSERT INTO sensor_history (
            object_id, ts, val1, val2, val3, alert_triggered, device_mac, linkquality, battery_mv
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
    )

    yield

    clients.mongo_client.close()
    clients.redis_client.close()
    clients.scylla_cluster.shutdown()


app = FastAPI(
    title="Smart Garden Irrigation — Polyglot NoSQL API",
    description="Навчальний проєкт на FastAPI з MongoDB, Redis та ScyllaDB",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/", include_in_schema=False)
def serve_frontend() -> FileResponse:
    """Віддає односторінковий інтерфейс index.html."""
    index_path = BASE_DIR / "index.html"
    if not index_path.exists():
        raise HTTPException(status_code=404, detail="Файл index.html не знайдено.")
    return FileResponse(index_path)


# ==============================================================================
# 1. MongoDB: Реєстр сенсорів та Правила автоматизації
# ==============================================================================


@app.get("/api/mongo/config")
def get_mongo_config() -> dict[str, Any]:
    """Повертає список усіх сенсорів із колекції sensors та поточне правило з rules."""
    sensors = [serialize_doc(doc) for doc in clients.mongo_db["sensors"].find({})]
    rule = serialize_doc(clients.mongo_db["rules"].find_one({}))
    return {
        "sensors": sensors,
        "rule": rule,
    }


@app.post("/api/mongo/sensors")
def create_sensor(payload: SensorCreate) -> dict[str, Any]:
    """Додає новий сенсор у MongoDB та ініціалізує початкове значення у Redis device:state."""
    sensors_col = clients.mongo_db["sensors"]
    code = payload.code.strip()

    if sensors_col.find_one({"code": code}):
        raise HTTPException(
            status_code=409,
            detail=f"Сенсор із кодом '{code}' вже існує в колекції sensors.",
        )

    specs = dict(payload.specs or {})
    ieee_addr = payload.ieee_address or f"0x00158d00{random.randint(0x10000000, 0xFFFFFFFF):08x}"
    vendor = payload.vendor or str(specs.get("vendor") or "Custom IoT")
    model = payload.model or str(specs.get("model") or "Z2M-Generic")

    doc = {
        "code": code,
        "name": payload.name.strip(),
        "ieee_address": ieee_addr,
        "vendor": vendor,
        "model": model,
        "unit": payload.unit.strip(),
        "specs": specs,
    }
    sensors_col.insert_one(doc)

    # Початкове значення для Redis Hash device:state
    v_min = specs.get("value_min")
    v_max = specs.get("value_max")
    if isinstance(v_min, (int, float)) and isinstance(v_max, (int, float)):
        initial_value = round((float(v_min) + float(v_max)) / 2.0, 2)
    else:
        initial_value = round(random.uniform(20.0, 55.0), 2)

    clients.redis_client.hset(
        REDIS_STATE_KEY,
        mapping={
            code: str(initial_value),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        },
    )

    return {
        "message": f"Сенсор '{code}' додано до MongoDB та ініціалізовано в Redis.",
        "sensor": serialize_doc(doc),
        "initial_redis_value": initial_value,
    }


@app.delete("/api/mongo/sensors/{code}")
def delete_sensor(code: str) -> dict[str, Any]:
    """Видаляє сенсор із колекції sensors у MongoDB."""
    result = clients.mongo_db["sensors"].delete_one({"code": code})
    if result.deleted_count == 0:
        raise HTTPException(status_code=404, detail=f"Сенсор '{code}' не знайдено.")

    clients.redis_client.hdel(REDIS_STATE_KEY, code)
    return {
        "message": f"Сенсор '{code}' видалено з MongoDB.",
        "deleted_code": code,
    }


@app.put("/api/mongo/rules")
def update_rule(payload: RuleUpdate) -> dict[str, Any]:
    """
    Оновлює поріг threshold у MongoDB rules, перевіряє поточне значення в Redis
    device:state та автоматично перемикає actuator_status у Redis.
    """
    rule = get_active_rule()
    new_operator = payload.operator or rule.get("operator", "<")
    if new_operator not in {"<", "<=", ">", ">=", "=="}:
        raise HTTPException(status_code=400, detail=f"Непідтримуваний оператор '{new_operator}'.")

    clients.mongo_db["rules"].update_one(
        {"_id": rule["_id"]},
        {"$set": {"threshold": float(payload.threshold), "operator": new_operator}},
    )
    updated_rule = get_active_rule()

    metric_code = str(updated_rule["metric"])
    current_state = clients.redis_client.hgetall(REDIS_STATE_KEY)
    raw_val = current_state.get(metric_code)

    new_actuator_status = current_state.get("actuator_status", updated_rule.get("normal_state", "NORMAL"))
    if raw_val is not None:
        try:
            metric_val = float(raw_val)
            new_actuator_status = compute_actuator_status(metric_val, updated_rule)
            clients.redis_client.hset(
                REDIS_STATE_KEY,
                mapping={
                    "actuator_status": new_actuator_status,
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                },
            )
        except ValueError:
            pass

    return {
        "message": "Правило оновлено в MongoDB, стан клапана в Redis перераховано.",
        "rule": serialize_doc(updated_rule),
        "actuator_status": new_actuator_status,
        "redis_state": clients.redis_client.hgetall(REDIS_STATE_KEY),
    }


# ==============================================================================
# 2. Redis Live State та Імітація потоку телеметрії
# ==============================================================================


@app.get("/api/redis/state")
def get_redis_state() -> dict[str, Any]:
    """Миттєво повертає всі поля з Redis Hash device:state."""
    state = clients.redis_client.hgetall(REDIS_STATE_KEY)
    return {
        "key": REDIS_STATE_KEY,
        "state": state,
    }


@app.post("/api/redis/simulate-tick")
def simulate_tick() -> dict[str, Any]:
    """
    Генерує новий поточний вимір, звіряє його з актуальним порогом із MongoDB,
    оновлює Redis Hash device:state та додає рядок у ScyllaDB.
    """
    rule = get_active_rule()
    object_id = str(rule.get("object_id", DEFAULT_OBJECT_ID))
    current_state = clients.redis_client.hgetall(REDIS_STATE_KEY)

    def next_bounded(key: str, default: float, delta: float, low: float, high: float) -> float:
        try:
            prev = float(current_state.get(key, default))
        except (TypeError, ValueError):
            prev = default
        # Періодично зміщуємо вологість до зони порогу, щоб наочно демонструвати спрацювання
        step = random.uniform(-delta, delta)
        return round(max(low, min(high, prev + step)), 2)

    # З ймовірністю 35% перемикаємо вологість через поріг правила для наочної демонстрації
    threshold_val = float(rule["threshold"])
    prev_moist = float(current_state.get("soil_moist", 34.0)) if str(current_state.get("soil_moist", "")).replace(".", "", 1).isdigit() else 34.0
    if random.random() < 0.35:
        if prev_moist >= threshold_val:
            soil_moist = round(max(10.0, threshold_val - random.uniform(2.5, 11.0)), 2)
        else:
            soil_moist = round(min(90.0, threshold_val + random.uniform(3.0, 14.0)), 2)
    else:
        soil_moist = next_bounded("soil_moist", 34.0, 5.5, 10.0, 90.0)

    air_temp = next_bounded("air_temp", 22.5, 1.2, 8.0, 38.0)

    metric_code = str(rule.get("metric", "soil_moist"))
    metric_for_rule = soil_moist if metric_code == "soil_moist" else next_bounded(metric_code, 30.0, 5.0, 0.0, 100.0)
    is_triggered = evaluate_rule(metric_for_rule, str(rule.get("operator", "<")), float(rule["threshold"]))
    actuator_status = str(rule.get("active_state", "ACTIVE")) if is_triggered else str(rule.get("normal_state", "NORMAL"))
    alert_triggered = 1 if is_triggered else 0

    try:
        prev_tank = float(current_state.get("tank_level", 75.0))
    except (TypeError, ValueError):
        prev_tank = 75.0
    tank_level = prev_tank - (random.uniform(0.3, 0.8) if is_triggered else random.uniform(0.0, 0.1))
    if tank_level < 20.0:
        tank_level = 92.0
    tank_level = round(max(5.0, min(100.0, tank_level)), 2)

    lqi = random.randint(120, 255)
    battery_mv = random.randint(2880, 3090)
    rssi_dbm = random.randint(-70, -45)

    now_utc = datetime.now(timezone.utc)
    now_iso = now_utc.isoformat()

    redis_updates: dict[str, str] = {
        "object_id": object_id,
        "soil_moist": str(soil_moist),
        "air_temp": str(air_temp),
        "tank_level": str(tank_level),
        "linkquality": str(lqi),
        "battery_mv": str(battery_mv),
        "rssi_dbm": str(rssi_dbm),
        "actuator_status": actuator_status,
        "updated_at": now_iso,
    }

    # Оновлюємо також додатково додані користувачем сенсори з MongoDB
    base_codes = {"soil_moist", "air_temp", "tank_level"}
    for sensor_doc in clients.mongo_db["sensors"].find({}):
        s_code = sensor_doc.get("code")
        if s_code and s_code not in base_codes:
            specs = sensor_doc.get("specs") or {}
            low = float(specs.get("value_min", 0.0)) if isinstance(specs.get("value_min"), (int, float)) else 0.0
            high = float(specs.get("value_max", 100.0)) if isinstance(specs.get("value_max"), (int, float)) else 100.0
            span = max(1.0, high - low)
            redis_updates[s_code] = str(next_bounded(s_code, (low + high) / 2.0, span * 0.06, low, high))

    clients.redis_client.hset(REDIS_STATE_KEY, mapping=redis_updates)

    # Запис у ScyllaDB
    ts_naive_utc = now_utc.replace(tzinfo=None)
    clients.scylla_session.execute(
        clients.scylla_insert_stmt,
        (
            object_id,
            ts_naive_utc,
            soil_moist,
            air_temp,
            tank_level,
            alert_triggered,
            DEFAULT_DEVICE_MAC,
            lqi,
            battery_mv,
        ),
    )

    return {
        "message": "Новий вимір згенеровано, збережено в Redis та записано в ScyllaDB.",
        "alert_triggered": alert_triggered,
        "actuator_status": actuator_status,
        "state": clients.redis_client.hgetall(REDIS_STATE_KEY),
    }


# ==============================================================================
# 3. ScyllaDB + Redis Cache-Aside: Агрегаційний дашборд часових рядів
# ==============================================================================


@app.get("/api/analytics")
def get_analytics() -> dict[str, Any]:
    """
    Патерн Cache-Aside:
    1) Перевіряє cache:dashboard:analytics у Redis.
    2) Якщо є — повертає із source = REDIS_CACHE_HIT та поточним ttl.
    3) Якщо немає — агрегує 12 годин зі ScyllaDB по годинах і кешує на 60 с.
    """
    cached_raw = clients.redis_client.get(REDIS_CACHE_KEY)
    if cached_raw:
        payload = json.loads(cached_raw)
        ttl = clients.redis_client.ttl(REDIS_CACHE_KEY)
        payload["source"] = "REDIS_CACHE_HIT"
        payload["ttl"] = max(0, ttl)
        return payload

    rule = get_active_rule()
    object_id = str(rule.get("object_id", DEFAULT_OBJECT_ID))

    now_utc = datetime.now(timezone.utc)
    cutoff_utc_naive = (now_utc - timedelta(hours=12)).replace(tzinfo=None)

    rows = clients.scylla_session.execute(
        """
        SELECT ts, val1, val2, val3, alert_triggered
        FROM sensor_history
        WHERE object_id = %s AND ts >= %s
        """,
        (object_id, cutoff_utc_naive),
    )

    # Готуємо рівно 12 погодинних бакетів у локальному часовому поясі для графіків
    current_local_hour = now_utc.astimezone().replace(minute=0, second=0, microsecond=0)
    buckets: dict[datetime, dict[str, Any]] = {}
    ordered_hours: list[datetime] = []
    for offset in range(11, -1, -1):
        hour_dt = current_local_hour - timedelta(hours=offset)
        ordered_hours.append(hour_dt)
        buckets[hour_dt] = {"values": [], "alerts_count": 0}

    total_points = 0
    for row in rows:
        if row.val1 is not None:
            total_points += 1
        row_local_hour = (
            row.ts.replace(tzinfo=timezone.utc)
            .astimezone()
            .replace(minute=0, second=0, microsecond=0)
        )
        if row_local_hour in buckets and row.val1 is not None:
            buckets[row_local_hour]["values"].append(float(row.val1))
            buckets[row_local_hour]["alerts_count"] += int(row.alert_triggered or 0)

    hourly_series = []
    for hour_dt in ordered_hours:
        vals = buckets[hour_dt]["values"]
        alerts = buckets[hour_dt]["alerts_count"]
        if vals:
            hourly_series.append(
                {
                    "hour": hour_dt.strftime("%H:00"),
                    "min_val": round(min(vals), 2),
                    "avg_val": round(sum(vals) / len(vals), 2),
                    "max_val": round(max(vals), 2),
                    "alerts_count": alerts,
                    "samples_count": len(vals),
                }
            )
        else:
            hourly_series.append(
                {
                    "hour": hour_dt.strftime("%H:00"),
                    "min_val": None,
                    "avg_val": None,
                    "max_val": None,
                    "alerts_count": 0,
                    "samples_count": 0,
                }
            )

    response_payload = {
        "object_id": object_id,
        "object_name": rule.get("object_name", "Система поливу саду"),
        "primary_metric": "soil_moist",
        "primary_unit": "%",
        "total_samples": total_points,
        "generated_at": now_utc.isoformat(),
        "hourly": hourly_series,
    }

    clients.redis_client.setex(
        REDIS_CACHE_KEY,
        CACHE_TTL_SECONDS,
        json.dumps(response_payload, ensure_ascii=False),
    )

    response_payload["source"] = "SCYLLADB_AGGREGATED_MISS"
    response_payload["ttl"] = CACHE_TTL_SECONDS
    return response_payload


@app.post("/api/cache/clear")
def clear_cache() -> dict[str, Any]:
    """Видаляє ключ cache:dashboard:analytics із Redis."""
    deleted = clients.redis_client.delete(REDIS_CACHE_KEY)
    return {
        "message": "Кеш аналітики в Redis очищено.",
        "deleted_keys": deleted,
        "cache_key": REDIS_CACHE_KEY,
    }
