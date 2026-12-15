# WDI_Airflow — конвеєр даних World Development Indicators

Проєкт для автоматизованого завантаження, обробки, збереження та візуалізації показників сталого розвитку країн світу. Джерело даних — World Development Indicators (WDI) Світового банку.

## 1. Архітектура

Apache Airflow керує ETL-процесом, Pandas забезпечує інтеграцію та перетворення даних, SQLite використовується як аналітичне сховище, Streamlit і Plotly — для інтерактивного аналізу. Розгортання локальне, без Docker, у двох Conda-середовищах із Python 3.11.

```text
World Bank REST API V2
         │ HTTP / JSON
         ▼
     client.py
         │
         ▼
Airflow (dags/wdi_etl.py)
         │ виклики функцій pipeline.py
         ▼
Extract → Transform → Validate → Load
         │                         │
         ▼                         ▼
   data/staging/            data/wdi.sqlite3
                                   │ SQL
                                   ▼
                          Streamlit / Plotly
```

Airflow відповідає за планування, залежності, повторні спроби та моніторинг задач. Прикладна логіка ETL не залежить від Airflow. Streamlit читає опубліковану базу та не звертається до зовнішнього API.

## 2. Структура проєкту

```text
WDI_Airflow/
├── dags/
│   └── wdi_etl.py
├── wdi/
│   ├── __init__.py
│   ├── config.py
│   ├── client.py
│   └── pipeline.py
├── scripts/
│   └── env.sh
├── tests/
│   └── test_pipeline.py
├── data/
│   ├── wdi.sqlite3                  # результат ETL
│   └── staging/
│       └── <run_hash>/
│           ├── countries.csv
│           ├── indicators.csv
│           ├── regional_long.csv
│           ├── regional_panel.csv
│           ├── regional_quality.csv
│           ├── regional_indicator_metadata.csv
│           ├── world_life_expectancy.csv
│           └── retrieved_at.txt
├── .airflow/                        # службові файли Airflow
│   ├── airflow.cfg
│   ├── airflow.db
│   └── logs/
├── dashboard.py
├── requirements-dashboard.txt
├── .gitignore
└── README.md
```

Каталоги `data/staging/` та `.airflow/` наповнюються під час роботи системи. Службову базу `.airflow/airflow.db` слід відрізняти від аналітичної бази `data/wdi.sqlite3`.

## 3. Програмні модулі

| Файл | Призначення та реалізація |
|---|---|
| `metals/__init__.py` | Ініціалізаційний файл Python-пакета `wdi`. |
| `metals/config.py` | Шляхи до даних, країни, групи, коди індикаторів та часовий діапазон. |
| `metals/client.py` | REST API-клієнт: HTTP-запити через `requests.Session`, пагінація, повторні спроби, нормалізація JSON. |
| `metals/pipeline.py` | Отримання, інтеграція, перевірка та публікація даних. |
| `dags/metals_price.py` | Визначення DAG засобами TaskFlow API Airflow 3: декоратори `@dag`, `@task`, розклад та залежності. |
| `dashboard.py` | Інтерфейс Streamlit, читання SQLite, фільтрація Pandas, графіки Plotly та експорт CSV. |
| `tests/test_pipeline.py` | Модульні тести Pytest для `build_panel()`. |

### API-клієнт (`metals/client.py`)

| Функція | Призначення |
|---|---|
| `wb_get()` | Виконує GET-запити, перевіряє HTTP-статус і структуру JSON, об'єднує сторінки відповіді. |
| `get_countries()` | Завантажує довідник країн та економік, виключає регіональні агрегати. |
| `get_indicators()` | Завантажує каталог WDI (`source/2/indicator`). |
| `load_series()` | Перевіряє коди країн, індикатор і роки, завантажує часові ряди та повертає DataFrame. |

HTTP-клієнт передбачає до трьох повторних спроб для тимчасових помилок, зокрема HTTP 429, 500, 502, 503, 504.

### ETL (`metals/pipeline.py`)

| Функція | Призначення |
|---|---|
| `workspace(run_id)` | Створює каталог запуску на основі перших 24 символів SHA-256 від `run_id`. |
| `extract(run_id)` | Завантажує довідники та часові ряди, формує проміжні CSV і фіксує час отримання. |
| `build_panel(long, countries)` | Перевіряє ключі, формує повну сітку спостережень, перетворює довгий формат на широкий, обчислює повноту. |
| `transform(run_id)` | Читає проміжні CSV, викликає `build_panel()` та зберігає панель і статистику пропусків. |
| `validate(run_id)` | Перевіряє розмір панелі, унікальність ключів, довідникову цілісність та узгодженість статистики. |
| `publish(run_id)` | Повторно перевіряє дані, створює SQLite, індекси та метадані запуску; замінює попередню базу. |

Для формування панелі використовуються `MultiIndex.from_product()`, `reindex()`, `unstack()` і `merge()`. Пропуски зберігаються як `NaN` у Pandas та `NULL` у SQLite. Публікація здійснюється через тимчасовий файл `publish.sqlite3` та його атомарну заміну в межах локальної файлової системи.

### DAG (`dags/metals_price.py`)

```text
extract_data → transform_data → validate_data → load_data
```

Кожна задача викликає відповідну функцію з `pipeline.py`, передаючи `run_id` із контексту Airflow. Дані передаються через CSV, а не XCom. Розклад — щопонеділка о 06:00 (`Europe/Kyiv`), `catchup=False`, `max_active_runs=1`, до двох повторних спроб із затримкою 2 хвилини.

## 4. Дані та сховище

Конфігурація охоплює 18 країн, 6 географічних груп, 11 показників економічної, соціальної та екологічної сфер за 2000–2023 роки.

| Географічна група | Коди країн |
|---|---|
| Європа | UKR, POL, DEU |
| Північна Америка | USA, CAN, MEX |
| Центральна Америка | GTM, CRI, PAN |
| Південна Америка | BRA, ARG, CHL |
| Азія | CHN, IND, JPN |
| Африка | ZAF, KEN, EGY |

| Сфера | Код WDI | Поле панелі |
|---|---|---|
| Економіка | `NY.GDP.PCAP.KD` | `gdp_per_capita_constant` |
| Економіка | `NY.GDP.MKTP.KD.ZG` | `gdp_growth` |
| Економіка | `SL.GDP.PCAP.EM.KD` | `gdp_per_worker` |
| Економіка | `EG.GDP.PUSE.KO.PP.KD` | `energy_productivity` |
| Соціальна сфера | `SP.DYN.LE00.IN` | `life_expectancy` |
| Соціальна сфера | `SH.DYN.MORT` | `under5_mortality` |
| Соціальна сфера | `SL.UEM.TOTL.ZS` | `unemployment` |
| Соціальна сфера | `SH.H2O.BASW.ZS` | `drinking_water_access` |
| Екологія | `EG.FEC.RNEW.ZS` | `renewable_energy` |
| Екологія | `AG.LND.FRST.ZS` | `forest_area` |
| Екологія | `EN.ATM.PM25.MC.M3` | `pm25_exposure` |

Географічні групи визначено конфігурацією проєкту, а не регіональним класифікатором Світового банку.

### Таблиці SQLite

| Таблиця | Вміст |
|---|---|
| `countries` | Довідник країн та економік. |
| `indicators` | Каталог індикаторів WDI. |
| `regional_long` | Спостереження у довгому форматі; ключ: країна, рік, показник. |
| `regional_panel` | Широка панель: 432 рядки, 15 стовпців; ключ: країна, рік. |
| `regional_quality` | Очікувані, доступні та пропущені значення за показниками. |
| `regional_indicator_metadata` | Метадані 11 вибраних індикаторів. |
| `world_life_expectancy` | Тривалість життя окремих економік за 2022 рік. |
| `pipeline_metadata` | `run_id`, `retrieved_at`, `published_at`. |

Повна сітка містить 18 × 24 × 11 = 4752 потенційні числові спостереження. Фактична кількість доступних значень залежить від API. База містить унікальні індекси `panel_key` та `observation_key`; зовнішні ключі не визначено.

## 5. Інформаційна панель

`dashboard.py` відкриває SQLite у режимі тільки для читання. Фільтри дозволяють вибирати географічні групи, країни, роки, тематичну сферу та показник.

| Вкладка | Функціональність |
|---|---|
| Динаміка | Інтерактивні часові ряди з групуванням за регіонами. |
| Зріз і таблиця | Порівняння країн за роком, таблиця відфільтрованих даних, експорт CSV. |
| Якість і метадані | Статистика пропусків усієї панелі та офіційні описи показників. |
| Світовий рейтинг | 15 економік із найбільшою доступною тривалістю життя за 2022 рік. |

## 6. Налаштування середовища

Скрипт `scripts/env.sh` визначає такі змінні:

| Змінна | Призначення |
|---|---|
| `WDI_PROJECT_ROOT` | Кореневий каталог проєкту. |
| `WDI_DATA_DIR` | Каталог даних. |
| `AIRFLOW_HOME` | Службовий каталог `.airflow/`. |
| `AIRFLOW__CORE__DAGS_FOLDER` | Каталог пошуку DAG — `dags/`. |
| `AIRFLOW__CORE__LOAD_EXAMPLES` | Вимкнення демонстраційних DAG. |
| `AIRFLOW__API__HOST` | Локальна адреса `127.0.0.1`. |
| `PYTHONPATH` | Доступ до пакета `wdi`. |

Airflow шукає DAG у налаштованому каталозі, а не в поточній директорії автоматично. Скрипт необхідно виконувати через `source` у кожному новому терміналі перед запуском компонентів.

## 7. Середовище Airflow
Потрібна встановлена Conda. Відкрийте Bash, розпакуйте архів та перейдіть у каталог `WDI_Airflow`.

```bash
conda create -n wdi-airflow python=3.11 pip -y
conda activate wdi-airflow
export AIRFLOW_VERSION=3.1.3
export CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt"
python -m pip install "apache-airflow==${AIRFLOW_VERSION}" pandas requests pytest --constraint "$CONSTRAINT_URL"
python -m pip check
airflow version
```

## 8. Налаштування, тестування та запуск Airflow
```bash
source scripts/env.sh
python -m pytest -v
airflow standalone
```
Модульні тести `test_grid`, `test_duplicate` та `test_unexpected` перевіряють формування повної сітки, виявлення дублікатів і некоректних ключів без звернення до API.

Standalone ініціалізує службову SQLite, запускає планувальник, DAG processor, API server та triggerer. Не закривайте термінал. Відкрийте http://127.0.0.1:8080; облікові дані admin дивіться у виводі standalone або файлі `.airflow/simple_auth_manager_passwords.json.generated` (не поширюйте його).

## 9. Запуск ETL
У вебінтерфейсі знайдіть `wdi_etl`, активуйте DAG та натисніть Trigger. У Graph перевірте послідовність extract_data → transform_data → validate_data → load_data. Усі задачі мають завершитися Success. Розклад — понеділок 06:00 Europe/Kyiv, catchup=False. Додатковий запуск з другого термінала:
```bash
conda activate wdi-airflow
cd /шлях/до/WDI_Airflow
source scripts/env.sh
airflow dags list
airflow dags list-import-errors
airflow dags unpause wdi_etl
airflow dags trigger wdi_etl
```
Запускати повторно лише після завершення попереднього, якщо потрібно уникнути зайвої черги. Вихід: `data/wdi.sqlite3`. Проміжні CSV зберігаються у `data/staging/` окремо за запусками. Видаляйте старі staging-каталоги лише коли немає активних виконань і не потрібно повторювати старі задачі.

## 10. Streamlit (інший термінал)
```bash
cd /шлях/до/WDI_Airflow
conda create -n wdi-dashboard python=3.11 pip -y
conda activate wdi-dashboard
python -m pip install -r requirements-dashboard.txt
source scripts/env.sh
python -m streamlit run dashboard.py --server.address 127.0.0.1 --server.port 8501
```
Відкрийте http://127.0.0.1:8501. Застосунок читає останню успішно опубліковану базу. Після нового ETL натисніть «Оновити дані». Фільтри не викликають API. Якщо бази ще немає, з'явиться повідомлення.

## 11. Контроль результатів
У середовищі wdi-airflow:
```bash
python - <<'PY'
import sqlite3
with sqlite3.connect('file:data/wdi.sqlite3?mode=ro', uri=True) as c:
    print(c.execute('SELECT COUNT(*) FROM regional_panel').fetchone())
    print(c.execute('SELECT SUM(total), SUM(available) FROM regional_quality').fetchone())
    print(c.execute('SELECT * FROM pipeline_metadata').fetchall())
PY
```
Очікування: 432 рядки, 4752 потенційні значення, фактична кількість доступних залежить від API. Географічні групи взято з ноутбука, а не з класифікації World Bank. Пропуски не імпутуються. Світовий рейтинг — за 2022 рік.

## 12. Повторний запуск / діагностика
Зупиніть процеси Ctrl+C у відповідних терміналах. Для наступного сеансу достатньо активувати відповідне Conda-середовище, перейти в каталог, виконати source scripts/env.sh та команду запуску. Не видаляйте `.airflow` або `data`, якщо потрібно зберегти історію чи дані. Якщо DAG відсутній, перевірте `airflow dags list-import-errors`, `echo "$AIRFLOW__CORE__DAGS_FOLDER"`, `which airflow`. Якщо Extract падає — відкрийте Logs задачі, перевірте мережу та каталог WDI. Якщо порт зайнятий — зупиніть попередній процес або задайте інший порт (Airflow: AIRFLOW__API__PORT, Streamlit: --server.port). Конфігурація призначена для локального використання. Не включайте `.airflow/` до публічних архівів: каталог містить службову конфігурацію та облікові дані.

## 13. Документація
- https://airflow.apache.org/docs/apache-airflow/3.1.3/installation/installing-from-pypi.html
- https://airflow.apache.org/docs/apache-airflow/3.1.3/start.html
- https://datahelpdesk.worldbank.org/knowledgebase/articles/889392
- https://docs.streamlit.io/
