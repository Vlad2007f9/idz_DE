# source scripts/env.sh from any directory
export WDI_PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export WDI_DATA_DIR="$WDI_PROJECT_ROOT/data"
export AIRFLOW_HOME="$WDI_PROJECT_ROOT/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$WDI_PROJECT_ROOT/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__API__HOST=127.0.0.1
export PYTHONPATH="$WDI_PROJECT_ROOT${PYTHONPATH:+:$PYTHONPATH}"
