"""
Скрипт початкового заповнення трьох NoSQL баз даних для варіанта:
"Система поливу саду"
Базові сенсори: soil_moist (%), air_temp (°C), tank_level (%)
Правило тригера: Якщо soil_moist < 30 -> клапан поливу ACTIVE (інакше NORMAL)
"""

from datetime import datetime, timedelta, timezone
import math
import random

from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from pymongo import MongoClient
import redis

# Конфігурація підключень
MONGO_URI = "mongodb://localhost:27017"
MONGO_DB_NAME = "app_db"

REDIS_HOST = "localhost"
REDIS_PORT = 6379

SCYLLA_HOSTS = ["localhost"]
SCYLLA_PORT = 9042
SCYLLA_KEYSPACE = "smart_monitoring"

OBJECT_ID = "garden_irrigation_01"
OBJECT_NAME = "Система поливу саду"
DEVICE_MAC = "00:15:8d:00:04:5b:2c:91"


def evaluate_rule(value: float, operator: str, threshold: float) -> bool:
    """Перевіряє умову спрацювання правила автоматизації."""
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


def seed_mongodb() -> dict:
    """Створює колекції sensors та rules у MongoDB і заповнює їх даними варіанта."""
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB_NAME]

    sensors_col = db["sensors"]
    rules_col = db["rules"]

    sensors_col.delete_many({})
    rules_col.delete_many({})

    base_sensors = [
        {
            "code": "soil_moist",
            "name": "Вологість ґрунту",
            "ieee_address": "0x00158d00045b2c91",
            "vendor": "Aqara",
            "model": "ZSS-Soil-M1",
            "unit": "%",
            "specs": {
                "value_min": 0.0,
                "value_max": 100.0,
                "accuracy": "±3%",
                "interface": "Zigbee 3.0 (Capacitive)",
                "probe_length_cm": 14,
                "soil_type_preset": "Чорнозем / Суглинок",
                "mount_zone": "Квітник та газон (ділянка А)",
            },
        },
        {
            "code": "air_temp",
            "name": "Температура повітря",
            "ieee_address": "0x00158d0007a19e34",
            "vendor": "Sensirion",
            "model": "SHT45-ZB",
            "unit": "°C",
            "specs": {
                "value_min": -20.0,
                "value_max": 60.0,
                "accuracy": "±0.2°C",
                "interface": "I2C / Zigbee 3.0",
                "calibration_date": "2026-04-02",
                "radiation_shield": True,
                "sampling_interval_sec": 60,
            },
        },
        {
            "code": "tank_level",
            "name": "Рівень води в резервуарі",
            "ieee_address": "0x00124b0024c81f09",
            "vendor": "Sonoff",
            "model": "TLC2206-ESP",
            "unit": "%",
            "specs": {
                "value_min": 0.0,
                "value_max": 100.0,
                "interface": "Tasmota Wi-Fi (Ultrasonic)",
                "tank_capacity_liters": 1000,
                "deadzone_cm": 12,
                "ip_rating": "IP67",
                "mount_zone": "Бак поливу (верхня кришка)",
            },
        },
    ]

    rule_doc = {
        "object_name": OBJECT_NAME,
        "object_id": OBJECT_ID,
        "metric": "soil_moist",
        "operator": "<",
        "threshold": 30.0,
        "active_state": "ACTIVE",
        "normal_state": "NORMAL",
        "actuator_name": "Клапан поливу",
    }

    sensors_col.insert_many(base_sensors)
    rules_col.insert_one(rule_doc)

    print(f"[MongoDB] Додано {len(base_sensors)} сенсори до '{MONGO_DB_NAME}.sensors'.")
    print(f"[MongoDB] Збережено правило тригера у '{MONGO_DB_NAME}.rules': {rule_doc['metric']} {rule_doc['operator']} {rule_doc['threshold']} -> {rule_doc['active_state']}.")
    client.close()
    return rule_doc


def seed_scylladb(rule_doc: dict) -> dict:
    """Створює keyspace smart_monitoring, таблицю sensor_history та генерує 720 записів за 12 годин."""
    cluster = Cluster(SCYLLA_HOSTS, port=SCYLLA_PORT)
    session = cluster.connect()

    # Визначаємо актуальний датацентр для NetworkTopologyStrategy
    dc_row = session.execute("SELECT data_center FROM system.local").one()
    dc_name = dc_row.data_center if dc_row and dc_row.data_center else "datacenter1"

    try:
        session.execute(
            f"""
            CREATE KEYSPACE IF NOT EXISTS {SCYLLA_KEYSPACE}
            WITH replication = {{'class': 'NetworkTopologyStrategy', '{dc_name}': 1}}
            AND tablets = {{'enabled': false}};
            """
        )
    except Exception:
        # Запасний варіант для старіших версій без параметра tablets
        session.execute(
            f"""
            CREATE KEYSPACE IF NOT EXISTS {SCYLLA_KEYSPACE}
            WITH replication = {{'class': 'NetworkTopologyStrategy', '{dc_name}': 1}};
            """
        )

    session.set_keyspace(SCYLLA_KEYSPACE)

    session.execute(
        """
        CREATE TABLE IF NOT EXISTS sensor_history (
            object_id text,
            ts timestamp,
            val1 double,
            val2 double,
            val3 double,
            alert_triggered int,
            device_mac text,
            linkquality int,
            battery_mv int,
            PRIMARY KEY (object_id, ts)
        ) WITH CLUSTERING ORDER BY (ts DESC);
        """
    )

    session.execute("TRUNCATE sensor_history;")

    insert_stmt = session.prepare(
        """
        INSERT INTO sensor_history (
            object_id, ts, val1, val2, val3, alert_triggered, device_mac, linkquality, battery_mv
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
    )

    now_utc = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    total_points = 720  # 12 годин з кроком 1 хвилина
    rows_args = []

    tank_level = 84.0
    threshold = float(rule_doc["threshold"])
    operator = rule_doc["operator"]

    random.seed(42)
    latest_sample = {}

    for i in range(total_points):
        # Від найстарішої точки (719 хв тому) до поточної
        ts = (now_utc - timedelta(minutes=(total_points - 1 - i))).replace(tzinfo=None)

        # Реалістичні коливання вологості ґрунту з кількома посушливими піками (< 30%)
        wave_primary = 42.0 + 16.0 * math.sin(i / 48.0)
        dry_dip = -19.0 * math.exp(-((i - 140) ** 2) / 520.0)
        dry_dip += -21.0 * math.exp(-((i - 365) ** 2) / 600.0)
        dry_dip += -18.0 * math.exp(-((i - 590) ** 2) / 480.0)
        dry_dip += -16.0 * math.exp(-((i - 705) ** 2) / 220.0)
        soil_moist = round(max(12.0, min(88.0, wave_primary + dry_dip + random.uniform(-2.2, 2.2))), 2)

        # Температура повітря в саду (°C)
        air_temp = round(
            max(10.0, min(34.0, 22.0 + 5.5 * math.sin((i - 120) / 110.0) + random.uniform(-0.6, 0.6))),
            2,
        )

        # Рівень води у баку: повільно падає при активному поливі, іноді поповнюється
        alert = 1 if evaluate_rule(soil_moist, operator, threshold) else 0
        if alert:
            tank_level -= random.uniform(0.12, 0.25)
        else:
            tank_level -= random.uniform(0.0, 0.02)
        if tank_level < 35.0:
            tank_level = 92.0
        tank_val = round(max(5.0, min(100.0, tank_level + random.uniform(-0.3, 0.3))), 2)

        lqi = random.randint(145, 255) if i % 29 != 0 else random.randint(110, 144)
        battery_mv = max(2850, min(3100, int(3060 - (i / total_points) * 75 + random.randint(-8, 8))))

        rows_args.append(
            (OBJECT_ID, ts, soil_moist, air_temp, tank_val, alert, DEVICE_MAC, lqi, battery_mv)
        )

        if i == total_points - 1:
            latest_sample = {
                "soil_moist": soil_moist,
                "air_temp": air_temp,
                "tank_level": tank_val,
                "alert_triggered": alert,
                "linkquality": lqi,
                "battery_mv": battery_mv,
                "ts": ts.replace(tzinfo=timezone.utc).isoformat(),
            }

    execute_concurrent_with_args(session, insert_stmt, rows_args, concurrency=50)
    alerts_total = sum(r[5] for r in rows_args)
    print(f"[ScyllaDB] Створено keyspace '{SCYLLA_KEYSPACE}' (DC={dc_name}) і додано {len(rows_args)} записів у 'sensor_history' (спрацювань: {alerts_total}).")

    cluster.shutdown()
    return latest_sample


def seed_redis(latest_sample: dict, rule_doc: dict) -> None:
    """Записує поточні значення сенсорів та діагностику телеметрії у Redis Hash device:state."""
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    is_active = evaluate_rule(
        float(latest_sample["soil_moist"]),
        rule_doc["operator"],
        float(rule_doc["threshold"]),
    )
    actuator_status = rule_doc["active_state"] if is_active else rule_doc["normal_state"]

    r.delete("device:state")
    r.delete("cache:dashboard:analytics")

    state_payload = {
        "object_id": OBJECT_ID,
        "soil_moist": str(latest_sample["soil_moist"]),
        "air_temp": str(latest_sample["air_temp"]),
        "tank_level": str(latest_sample["tank_level"]),
        "linkquality": str(latest_sample["linkquality"]),
        "battery_mv": str(latest_sample["battery_mv"]),
        "rssi_dbm": str(random.randint(-68, -46)),
        "actuator_status": actuator_status,
        "updated_at": latest_sample["ts"],
    }

    r.hset("device:state", mapping=state_payload)
    print(f"[Redis] Записано початковий стан у Hash 'device:state': {state_payload}")
    r.close()


def main() -> None:
    print("=== Початкове заповнення баз даних (Система поливу саду) ===")
    rule_doc = seed_mongodb()
    latest_sample = seed_scylladb(rule_doc)
    seed_redis(latest_sample, rule_doc)
    print("=== Готово! Усі три бази даних успішно ініціалізовано. ===")


if __name__ == "__main__":
    main()
