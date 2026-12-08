# WDI Data Pipeline — локальний запуск (Ubuntu/Xubuntu)

## 1. Середовище Airflow
Потрібна встановлена Conda. Відкрийте Bash, розпакуйте ZIP та перейдіть у каталог WDI_Airflow.

```bash
conda create -n wdi-airflow python=3.11 pip -y
conda activate wdi-airflow
export AIRFLOW_VERSION=3.1.3
export CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt"
python -m pip install "apache-airflow==${AIRFLOW_VERSION}" pandas requests pytest --constraint "$CONSTRAINT_URL"
python -m pip check
airflow version
```

## 2. Налаштування та тести
```bash
source scripts/env.sh
python -m pytest -q
airflow standalone
```
Standalone ініціалізує службову SQLite, запускає планувальник, DAG processor, API server та triggerer. Не закривайте термінал. Відкрийте http://127.0.0.1:8080; облікові дані admin дивіться у виводі standalone або файлі `.airflow/simple_auth_manager_passwords.json.generated` (не поширюйте його).

## 3. Запуск ETL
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

## 4. Streamlit (інший термінал)
```bash
cd /шлях/до/WDI_Airflow
conda create -n wdi-dashboard python=3.11 pip -y
conda activate wdi-dashboard
python -m pip install -r requirements-dashboard.txt
source scripts/env.sh
python -m streamlit run dashboard.py --server.address 127.0.0.1 --server.port 8501
```
Відкрийте http://127.0.0.1:8501. Застосунок читає останню успішно опубліковану базу. Після нового ETL натисніть «Оновити дані». Фільтри не викликають API. Якщо бази ще немає, з'явиться повідомлення.

## 5. Контроль результатів
У середовищі wdi-airflow:
```bash
python - <<'PY'
import sqlite3
with sqlite3.connect('data/wdi.sqlite3') as c:
    print(c.execute('SELECT COUNT(*) FROM regional_panel').fetchone())
    print(c.execute('SELECT SUM(total), SUM(available) FROM regional_quality').fetchone())
    print(c.execute('SELECT * FROM pipeline_metadata').fetchall())
PY
```
Очікування: 432 рядки, 4752 потенційні значення, фактична кількість доступних залежить від API. Географічні групи взято з ноутбука, а не з класифікації World Bank. Пропуски не імпутуються. Світовий рейтинг — за 2022 рік.

## 6. Повторний запуск / діагностика
Зупиніть процеси Ctrl+C у відповідних терміналах. Для наступного сеансу достатньо активувати відповідне Conda-середовище, перейти в каталог, виконати source scripts/env.sh та команду запуску. Не видаляйте `.airflow` або `data`, якщо потрібно зберегти історію чи дані. Якщо DAG відсутній, перевірте `airflow dags list-import-errors`, `echo "$AIRFLOW__CORE__DAGS_FOLDER"`, `which airflow`. Якщо Extract падає — відкрийте Logs задачі, перевірте мережу та каталог WDI. Якщо порт зайнятий — зупиніть попередній процес або задайте інший порт (Airflow: AIRFLOW__API__PORT, Streamlit: --server.port). Це локальна конфігурація, не production.

## 7. Документація
- https://airflow.apache.org/docs/apache-airflow/3.1.3/installation/installing-from-pypi.html
- https://airflow.apache.org/docs/apache-airflow/3.1.3/start.html
- https://datahelpdesk.worldbank.org/knowledgebase/articles/889392
- https://docs.streamlit.io/

Перевірено три модульні тести без мережі та синтаксис Python. Повний запуск Airflow, реальні API-запити і браузерна перевірка Streamlit у цьому середовищі не виконувалися. Версію Airflow зафіксовано; залежності Streamlit задано діапазонами. Основний регіональний набір і світовий рейтинг збережено, проміжний демонстраційний набір із п'яти країн окремо не формується.
