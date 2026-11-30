from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from etl.setup_dw import recreate_data_warehouse

with DAG(
    dag_id="adventureworks_dw_reset",
    description="Recria o DW a partir de ddl/01_ddl_data_warehouse.sql",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["adventureworks", "data-warehouse", "manutencao"],
) as dag:

    PythonOperator(
        task_id="recriar_data_warehouse",
        python_callable=recreate_data_warehouse,
    )
