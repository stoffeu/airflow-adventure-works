import os

MSSQL_CONN_ID = os.getenv("ETL_MSSQL_CONN_ID", "adventureworks_mssql")
POSTGRES_CONN_ID = os.getenv("ETL_POSTGRES_CONN_ID", "dw_postgres")

ODBC_DRIVER = os.getenv("ETL_ODBC_DRIVER", "ODBC Driver 18 for SQL Server")

AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
DDL_FILE = os.path.join(AIRFLOW_HOME, "ddl", "01_ddl_data_warehouse.sql")
KPI_SQL_FILE = os.path.join(AIRFLOW_HOME, "sql_kpis", "02_kpis_sql.sql")
KPI_OUTPUT_DIR = os.path.join(AIRFLOW_HOME, "output", "kpis")

DIM_DATE_MIN_START = "2010-01-01"
