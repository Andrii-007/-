# Система поливу саду — Polyglot NoSQL Monitoring (FastAPI)

Локальний навчальний веб-проєкт розумного IoT-моніторингу (**Варіант №14: «Система поливу саду»**) на базі **FastAPI** та трирівневої архітектури NoSQL баз даних: **MongoDB**, **Redis** і **ScyllaDB**.

---

## Варіант №14

- **Об'єкт моніторингу:** Система поливу саду (`object_id = "garden_irrigation_01"`)
- **Базові сенсори:**
  1. `soil_moist` (`%`) — вологість ґрунту (`val1` у ScyllaDB)
  2. `air_temp` (`°C`) — температура повітря (`val2` у ScyllaDB)
  3. `tank_level` (`%`) — рівень води в резервуарі (`val3` у ScyllaDB)
- **Правило автоматизації:** якщо `soil_moist < 30` → відкрити клапан поливу (`actuator_status = "ACTIVE"`), інакше `"NORMAL"`.

---

## Архітектура та ролі баз даних

| База даних | Порт | Призначення у проєкті |
| --- | --- | --- |
| **MongoDB** (`app_db`) | `27017` | Документний реєстр сенсорів (`sensors`) із поліморфним вкладеним полем `specs` та правила автоматизації (`rules`). |
| **Redis** | `6379` | Миттєвий стан об'єкта та діагностика (`Hash device:state`), а також кешування агрегаційних графіків за патерном **Cache-Aside** (`String cache:dashboard:analytics`, `TTL = 60` с). |
| **ScyllaDB** (`smart_monitoring`) | `9042` | Wide-column сховище часових рядів (`sensor_history` з `PRIMARY KEY (object_id, ts) WITH CLUSTERING ORDER BY (ts DESC)`), 720+ історичних записів для погодинної аналітики. |

---

## Структура проєкту

```text
.
├── docker-compose.yml   # Конфігурація контейнерів MongoDB, Redis і ScyllaDB
├── requirements.txt     # Залежності Python (FastAPI, Uvicorn, драйвери БД)
├── seed_data.py         # Початкова ініціалізація та наповнення всіх 3 баз даних
├── main.py              # FastAPI бекенд (REST API + Cache-Aside + роздача UI)
├── index.html           # Дашборд (Tailwind CSS CDN + Chart.js CDN)
└── README.md            # Документація проєкту
```

---

## Швидкий запуск

### 1. Запуск баз даних у Docker
Переконайтеся, що запущений **Docker Desktop**, і виконайте у корені проєкту:

```bash
docker compose up -d
```

Дочекайтеся готовності **ScyllaDB** (~30–45 секунд) та перевірте статус:

```bash
docker exec -it database_lab_scylla nodetool status
```

Коли біля вузла з'явиться статус **`UN`** (*Up / Normal*), база готова приймати підключення.

### 2. Встановлення залежностей Python
Рекомендується Python **3.11–3.13** (у `requirements.txt` включено `pyasyncore` для сумісності `cassandra-driver` на Windows із Python 3.12+):

```bash
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1

pip install -r requirements.txt
```

### 3. Заповнення баз даних (`seed_data.py`)
```bash
python seed_data.py
```

Скрипт:
- створює 3 документи сенсорів і правило тригера в **MongoDB**;
- створює keyspace `smart_monitoring` (`NetworkTopologyStrategy`, `tablets = {'enabled': false}`) і генерує **720 записів** за останні 12 годин у **ScyllaDB**;
- записує актуальний стан і телеметрію в Redis Hash `device:state`.

### 4. Запуск FastAPI та відкриття дашборду
```bash
uvicorn main:app --reload --port 8000
```

Після запуску відкрийте у браузері: **`http://localhost:8000`**

---

## Основні API-маршрути (`main.py`)

- `GET /` — віддає веб-інтерфейс `index.html`
- **MongoDB:**
  - `GET /api/mongo/config` — список сенсорів і поточне правило автоматизації
  - `POST /api/mongo/sensors` — додає новий сенсор із поліморфним `specs` та ініціалізує його в Redis
  - `DELETE /api/mongo/sensors/{code}` — видаляє сенсор із MongoDB та очищує ключ із `device:state`
  - `PUT /api/mongo/rules` — оновлює `threshold` у MongoDB і миттєво перераховує `actuator_status` у Redis
- **Redis Live State:**
  - `GET /api/redis/state` — миттєво повертає всі поля Redis Hash `device:state`
  - `POST /api/redis/simulate-tick` — генерує новий вимір, перевіряє тригер із MongoDB, оновлює Redis і записує рядок у ScyllaDB
- **ScyllaDB + Cache-Aside:**
  - `GET /api/analytics` — повертає погодинні агрегації (`min_val`, `avg_val`, `max_val`, `alerts_count`) за 12 годин зі статусом `REDIS_CACHE_HIT` (+ поточний `ttl`) або `SCYLLADB_AGGREGATED_MISS` (кешує на 60 с)
  - `POST /api/cache/clear` — видаляє ключ `cache:dashboard:analytics` із Redis
