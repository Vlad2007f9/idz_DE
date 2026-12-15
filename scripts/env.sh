# source scripts/env.sh from any directory
export METALS_PROJECT_ROOT="/mnt/c/Users/Admin/PycharmProjects/idz_DE/Metals-airflow"
export METALS_DATA_DIR="$METALS_PROJECT_ROOT/data"
export AIRFLOW_HOME="$METALS_PROJECT_ROOT/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$METALS_PROJECT_ROOT/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__API__HOST=127.0.0.1
export PYTHONPATH="$METALS_PROJECT_ROOT${PYTHONPATH:+:$PYTHONPATH}"
