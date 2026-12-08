from datetime import timedelta
import pendulum
from airflow.sdk import dag, task, get_current_context

@dag(dag_id='wdi_etl', schedule='0 6 * * 1', start_date=pendulum.datetime(2026,1,1,tz='Europe/Kyiv'), catchup=False, max_active_runs=1, default_args={'retries':2,'retry_delay':timedelta(minutes=2)}, tags=['wdi','etl'])
def wdi_etl():
    @task
    def extract_data():
        from wdi.pipeline import extract
        extract(get_current_context()['run_id'])
    @task
    def transform_data():
        from wdi.pipeline import transform
        transform(get_current_context()['run_id'])
    @task
    def validate_data():
        from wdi.pipeline import validate
        validate(get_current_context()['run_id'])
    @task
    def load_data():
        from wdi.pipeline import publish
        publish(get_current_context()['run_id'])
    extract_data() >> transform_data() >> validate_data() >> load_data()

wdi_etl()
