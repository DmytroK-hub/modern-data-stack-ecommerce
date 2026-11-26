# Modern Data Stack: Мікрокредитування

Навчальний end-to-end проєкт з дисципліни «Технології сховищ даних» (НУ «Львівська політехніка»).
Варіант 10: сервіс мікрокредитування.

Проєкт демонструє повний цикл роботи з даними за принципами **Modern Data Stack**: від генерації «сирих» даних до аналітичних дашбордів і автоматичної документації з картою походження даних (Data Lineage).

**Автор:** Дмитро Куцупера ([DmytroK-hub](https://github.com/DmytroK-hub))

## Технології

| Шар | Інструмент | Для чого використано |
|---|---|---|
| Мова / генерація даних | **Python** (pandas, Faker, SQLAlchemy) | Генерація синтетичних даних і завантаження їх у сховище (Extract & Load) |
| Інфраструктура | **Docker**, Docker Compose | Запуск PostgreSQL і Metabase у контейнерах однією командою |
| Сховище даних (DWH) | **PostgreSQL 15** | Схема `raw` (сирі дані) і схема `analytics` (вітрини) |
| Трансформація | **dbt Core** | SQL-моделі staging → marts (схема «Зірка»), тести якості, документація |
| Оркестрація | **Apache Airflow** | Щоденний DAG: завантаження → `dbt run` → `dbt test` |
| BI / візуалізація | **Metabase** | Аналітичні графіки на основі вітрин даних |
| Data Governance | **dbt docs** | Автоматична документація і граф Data Lineage |
| Контроль версій | **Git**, GitHub | Історія змін і портфоліо проєкту |

## Етапи проєкту

| Етап | Що робиться | Інструменти | Статус |
|---|---|---|---|
| ЛР №1: Extract & Load | Генерація даних і завантаження в сирий шар `raw` | Python, Docker, PostgreSQL | ✅ |
| ЛР №2: Transform | Очищення даних і модель «Зірка» | dbt Core | ✅ |
| ЛР №3: Orchestration | Автоматичний запуск пайплайна за розкладом | Apache Airflow | ✅ |
| ЛР №4: BI & Governance | Дашборди та Data Lineage | Metabase, dbt docs | ✅ |

## Загальна архітектура

```
 Python + Faker               PostgreSQL (Docker)                       Metabase (Docker)
data_generator.py ──► схема raw ──► dbt staging ──► dbt marts ──────► графіки / дашборд
        │             (сирі дані)    (views)      (tables, «Зірка»)
        └──► data_lake/*.parquet                        │
                                                         └──► dbt docs: документація + Data Lineage

             └──────────────── Apache Airflow (DAG @daily) керує всім конвеєром ────────────────┘
```

## Результати проєкту

### 1. Дашборд Metabase: «Динаміка видачі кредитів»

Кількість виданих мікрокредитів по місяцях (таблиця `analytics.fct_issued_loans`, групування за `issued_at`, лінійний графік).

![Metabase: Динаміка видачі кредитів](images/metabase_loans_dynamics.png)

### 2. Дашборд Metabase: «Топ-5 позичальників за кількістю кредитів»

Об'єднання (Join) `fct_issued_loans` і `dim_borrowers` за `borrower_id`, підрахунок кредитів на позичальника, сортування за спаданням, ліміт 5 (стовпчикова діаграма).

![Metabase: Топ-5 позичальників](images/metabase_top5_borrowers.png)

### 3. Data Lineage (dbt docs)

Граф походження даних: **sources** (`raw_ecommerce.*`) → **staging** (`stg_*`) → **marts** (`dim_*`, `fct_*`).

![dbt Data Lineage Graph](images/dbt_lineage_graph.png)

### 4. Оркестрація (Airflow)

Успішне виконання DAG-а `ecommerce_elt_pipeline` з трьома тасками (див. розділ «Оркестрація» нижче).

![Airflow DAG ecommerce_elt_pipeline — Graph](docs/airflow_dag_graph.png)

## Архітектура (ЛР №1)

```
data_generator.py (Python + Faker)
        │
        ├──► data_lake/*.parquet          (імітація Озера Даних)
        │
        └──► PostgreSQL у Docker          (сховище ecommerce_dwh)
                 └── схема raw            (дані «як є», без змін)
```

Дані потрапляють у схему `raw` без жодної обробки. Очищення відбувається на наступному етапі (dbt, ЛР №2).

## Модель даних

**Виміри**

- `borrowers` (позичальники): ПІБ, email, телефон, місто, дата народження, місячний дохід, дата реєстрації
- `loan_types` (типи позик): назва, мінімальна та максимальна сума, річна ставка, максимальний термін
- `credit_scores` (кредитні рейтинги): бал 300–850, клас ризику A–E, кредитне бюро, дата оцінки

**Факти**

- `issued_loans` (видані кредити): позичальник, тип позики, сума, ставка, термін, дата видачі, статус
- `repayments` (погашення): кредит, позичальник, дата і сума платежу, спосіб оплати, прострочка, коментар

**Додаткове завдання ЛР №1**

- `reviews` (відгуки): `review_id`, `loan_type_id`, `borrower_id`, `rating` (1–5), `comment` (приблизно 20% порожні). Позичальники оцінюють кредитні продукти. Поля з методички `product_id` і `user_id` у цьому варіанті відповідають `loan_type_id` (тип позики) та `borrower_id` (позичальник).

```
loan_types ──< issued_loans >── borrowers ──── credit_scores
    │               │                │
    │               └──< repayments >┘
    │                                │
    └──────────< reviews >───────────┘
```

### Навмисні проблеми якості даних

У сирих даних спеціально залишено помилки, щоб у ЛР №2 їх очистити:

- приблизно 10% позичальників не мають email (`NULL`);
- приблизно 5% позичальників продубльовано;
- приблизно 20% платежів і 20% відгуків не мають коментаря (`NULL`).

## Як запустити

Потрібні: Python 3.9+, Git, Docker Desktop.

```bash
# 1. Клонувати репозиторій
git clone https://github.com/DmytroK-hub/modern-data-stack-ecommerce.git
cd modern-data-stack-ecommerce

# 2. Створити та активувати віртуальне середовище
python -m venv venv
venv\Scripts\activate          # Windows
# source venv/bin/activate     # macOS / Linux

# 3. Встановити залежності
pip install -r requirements.txt

# 4. Запустити PostgreSQL і Metabase у Docker
docker compose up -d

# 5. Згенерувати дані та завантажити їх у сховище
python data_generator.py
```

Скрипт можна запускати повторно: таблиці щоразу повністю перезаписуються (`if_exists='replace'`), тому дублів між запусками не буде.

### Перевірка результату

```bash
docker exec -it dwh_postgres psql -U admin -d ecommerce_dwh -c "\dt raw.*"
```

Параметри підключення до сховища: host `localhost`, порт `5432`, база `ecommerce_dwh`, користувач `admin`, пароль `adminpassword`.

## Трансформація даних (ЛР №2, dbt)

На цьому етапі сирі дані зі схеми `raw` очищуються та перетворюються на модель «Зірка» за методологією Кімбола. Усі трансформації написані як SQL-запити (SELECT) у dbt, результат записується у схему `analytics`.

```
схема raw (ЛР №1)          staging (views)            marts (tables, «Зірка»)
borrowers      ──────────► stg_borrowers   ─────────► dim_borrowers
loan_types     ──────────► stg_loan_types  ─────────► dim_loan_types
issued_loans   ──────────► stg_issued_loans ────────► fct_issued_loans
```

Відповідність прикладу з методички: `users` → `borrowers`, `products` → `loan_types`, `orders` → `issued_loans`.

### Структура dbt-проєкту

```
ecommerce_dbt/
├── dbt_project.yml              # налаштування проєкту: staging → view, marts → table
├── profiles.yml                 # підключення до DWH (не в Git, див. нижче)
└── models/
    ├── staging/                 # шар легкого очищення (views)
    │   ├── src_ecommerce.yml    # опис джерел: таблиці схеми raw
    │   ├── schema.yml           # тести якості для staging (ЛР №3)
    │   ├── stg_borrowers.sql    # видалення дублікатів (ROW_NUMBER), NULL email → unknown@example.com
    │   ├── stg_loan_types.sql   # очищення «цін»: суми та ставка не менші за 0
    │   └── stg_issued_loans.sql # приведення типів, issue_date → issued_at
    └── marts/                   # вітрини даних, схема «Зірка» (tables)
        ├── schema.yml           # описи вітрин і колонок + тести (ЛР №4)
        ├── dim_borrowers.sql    # вимір: позичальники
        ├── dim_loan_types.sql   # вимір: типи позик
        └── fct_issued_loans.sql # факт: видані кредити + total_amount
```

| Модель | Тип | Опис |
|---|---|---|
| `stg_borrowers` | view | Позичальники без дублікатів (1050 → 1000 рядків), порожні email замінено |
| `stg_loan_types` | view | Типи позик; `min_amount`, `max_amount`, `annual_interest_rate` не менші за 0 |
| `stg_issued_loans` | view | Видані кредити з приведеними типами |
| `dim_borrowers` | table | Вимір «Позичальник» |
| `dim_loan_types` | table | Вимір «Тип позики» |
| `fct_issued_loans` | table | Факт «Виданий кредит»; приєднано лише існуючих позичальників і типи позик |

`total_amount` у `fct_issued_loans` є аналогом `quantity * price` з методички: це сума до повернення з урахуванням відсотків,
`amount * (1 + annual_interest_rate / 100 * term_days / 365)`.

### Запуск dbt

```bash
cd ecommerce_dbt
set DBT_PROFILES_DIR=.             # Windows CMD
# $env:DBT_PROFILES_DIR="."        # Windows PowerShell
dbt debug                          # перевірка підключення
dbt run                            # побудова моделей у схемі analytics
dbt test                           # тести якості даних (unique, not_null)
```

Файл `profiles.yml` містить пароль до бази, тому додано в `.gitignore`. Для запуску створіть його в папці `ecommerce_dbt/`:

```yaml
ecommerce_dbt:
  target: dev
  outputs:
    dev:
      type: postgres
      host: localhost
      user: admin
      password: adminpassword
      port: 5432
      dbname: ecommerce_dwh
      schema: analytics
      threads: 4
      keepalives_idle: 0
```

## Оркестрація (ЛР №3, Apache Airflow)

Конвеєр `ecommerce_elt_pipeline` (файл `airflow/dags/ecommerce_pipeline.py`) запускається щодня (`@daily`) і складається з трьох тасків:

1. `extract_and_load_raw_data` (PythonOperator) — генерація та завантаження «сирих» даних у схему `raw` (функція `load_data_to_dwh` з ЛР №1, `airflow/dags/scripts/data_generator.py`);
2. `dbt_run_transformations` (BashOperator) — `dbt run`, побудова staging- та marts-моделей (ЛР №2);
3. `dbt_test_task` (BashOperator) — `dbt test`, перевірка якості даних: `unique` та `not_null` для `stg_borrowers.borrower_id` (`ecommerce_dbt/models/staging/schema.yml`).

Залежності: `extract_load_task >> dbt_run_task >> dbt_test_task`.

Запуск (Airflow 2.11.2 у WSL2 Ubuntu):

```bash
export AIRFLOW_HOME=$(pwd)/airflow
airflow standalone
```

## BI та Data Governance (ЛР №4)

### Metabase

Metabase додано в `docker-compose.yml` як окремий сервіс поруч із `dwh_postgres`:

```yaml
  metabase:
    image: metabase/metabase:latest
    container_name: metabase
    ports:
      - "3000:3000"
    depends_on:
      - dwh_postgres
```

Після `docker compose up -d` Metabase доступний за адресою http://localhost:3000.

Параметри підключення до DWH у Metabase:

| Поле | Значення |
|---|---|
| Display name | Ecommerce DWH |
| Host | `dwh_postgres` |
| Port | 5432 |
| Database name | `ecommerce_dwh` |
| Username / Password | `admin` / `adminpassword` |

> Host — це **ім'я сервісу з docker-compose**, а не `localhost`: обидва контейнери знаходяться в одній Docker-мережі, і всередині контейнера Metabase `localhost` вказує на сам Metabase, а не на базу.

Побудовані запитання (колекція «Наша аналітика»):

| Назва | Дані | Тип |
|---|---|---|
| Динаміка видачі кредитів | `fct_issued_loans`: Count of rows за `issued_at` (місяць) | Line |
| Топ-5 позичальників за кількістю кредитів | `fct_issued_loans` ⋈ `dim_borrowers` (`borrower_id`): Count за `full_name`, сортування ↓, ліміт 5 | Bar |

### Документація та Data Lineage (dbt docs)

Описи вітрин і колонок задано у `ecommerce_dbt/models/marts/schema.yml` (підхід **Docs as Code**: документація зберігається поруч із кодом і завжди відповідає актуальному стану моделей). Там же додано тести `unique` і `not_null` для `fct_issued_loans.loan_id` та `dim_borrowers.borrower_id` (`dbt test`: PASS=6).

```bash
cd ecommerce_dbt
dbt docs generate     # генерує target/manifest.json і target/catalog.json
dbt docs serve        # відкриває документацію на http://localhost:8080
```

Граф залежностей dbt будує автоматично з функцій `source()` і `ref()` у SQL-моделях. Кнопка **View Lineage Graph** (у нижньому правому куті) показує шлях даних від джерел `raw_ecommerce` через staging до вітрин.

## Структура репозиторію

```
├── airflow/
│   └── dags/
│       ├── ecommerce_pipeline.py   # DAG конвеєра (ЛР №3)
│       └── scripts/                # скрипт завантаження для Airflow
├── data_generator.py    # генерація даних + завантаження в DWH (ЛР №1)
├── ecommerce_dbt/       # dbt-проєкт: трансформації, тести, документація (ЛР №2–4)
├── docs/                # скриншот Airflow DAG (ЛР №3)
├── images/              # скриншоти Metabase і Data Lineage (ЛР №4)
├── docker-compose.yml   # контейнери PostgreSQL і Metabase
├── requirements.txt     # Python-залежності
├── .gitignore
└── README.md
```
