import tempfile
from datetime import timedelta, datetime, timezone
import pendulum
from airflow.sdk import dag, task
from datetime import date
import firebase_admin
from firebase_admin import credentials, db
from pathlib import Path
import pandas as pd
from contextlib import closing
import sqlite3

DATA_DIR = Path("/mnt/c/Users/Admin/PycharmProjects/idz_DE/Metals-airflow/data")
CRED_PATH = Path(
    "/mnt/c/Users/Admin/PycharmProjects/idz_DE/Metals-airflow/"
    "lab3-de-firebase-adminsdk-fbsvc-21a58ed6f5.json"
)
DB_URL = "https://lab3-de-default-rtdb.firebaseio.com"
DB_PATH = DATA_DIR / "metals.sqlite3"
CSV_PATH = DATA_DIR / "metals_prices.csv"

@dag(dag_id='metal_etl', schedule='0 6 * * 1', start_date=pendulum.datetime(2026,1,1,tz='Europe/Kyiv'), catchup=False, max_active_runs=1, default_args={'retries':2,'retry_delay':timedelta(minutes=2)}, tags=['metals','firebase'])
def metal_etl():
    @task
    def fetch_metals(range_start='1990-04-02', range_end=date.today().strftime('%Y-%m-%d')):
        if not firebase_admin._apps:
            cred = credentials.Certificate(str(CRED_PATH))
            firebase_admin.initialize_app(cred, {'databaseURL': DB_URL})

        raw_data = db.reference("historical_data").get() or {}

        filtered = {data_key : value for data_key, value in raw_data.items() if range_start <= data_key <= range_end}

        return filtered

    @task
    def save_prices(records):

        DATA_DIR.mkdir(parents=True, exist_ok=True)
        out_file = DATA_DIR / "metals_prices.csv"

        df = pd.DataFrame.from_dict(records, orient='index')
        df.index = pd.to_datetime(df.index, errors="coerce")
        df = df[df.index.notna()].sort_index()
        df = df[~df.index.duplicated(keep="last")]

        for col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

        df_out = df.copy()
        df_out.insert(0, "Date", df_out.index.strftime("%Y-%m-%d"))

        df_out.to_csv(out_file, index=False, encoding="utf-8", na_rep="")

        published_at = datetime.now(timezone.utc).isoformat()
        with tempfile.NamedTemporaryFile(mode="wb", suffix=".sqlite3", dir=DATA_DIR, delete=False) as tmp_file:
            tmp_path = Path(tmp_file.name)

        try:
            with closing(sqlite3.connect(tmp_path)) as conn, conn:
                df_out.to_sql("metals_prices", conn, index=False, if_exists="replace")
                pd.DataFrame([{"published_at": published_at, "rows_count": len(df_out)}]).to_sql(
                    "pipeline_metadata", conn, index=False, if_exists="replace"
                )
            tmp_path.replace(DB_PATH)
        finally:
            tmp_path.unlink(missing_ok=True)

        return {"csv": str(CSV_PATH), "sqlite": str(DB_PATH), "rows": len(df_out)}

    fetched = fetch_metals()
    save_prices(fetched)

metal_etl()
