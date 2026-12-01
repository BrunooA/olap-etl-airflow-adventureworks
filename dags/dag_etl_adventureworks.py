from datetime import datetime, timedelta
import os
import sys
from pathlib import Path

from dotenv import load_dotenv
from airflow import DAG
from airflow.operators.python import PythonOperator

# Localiza a raiz do projeto e a pasta etl/ a partir de dags/
PROJECT_ROOT = Path(__file__).resolve().parent.parent
ETL_DIR = PROJECT_ROOT / "etl"

for p in (str(PROJECT_ROOT), str(ETL_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

# Carrega variáveis de ambiente da raiz do projeto ou de etl/.env
for env_candidate in (PROJECT_ROOT / ".env", ETL_DIR / ".env"):
    if env_candidate.exists():
        load_dotenv(env_candidate)
        break

import etl_incremental as etl_mod  # noqa: E402


def _run_dimensions(**context):
    force_full = bool((context.get("dag_run").conf or {}).get("full", False)) if context.get("dag_run") else False
    src_engine, dw_engine = etl_mod.get_engines()

    dimension_steps = [
        ("Production.Product", etl_mod.extract_products, etl_mod.load_dim_product_scd2),
        ("Sales.Customer", etl_mod.extract_customers, etl_mod.load_dim_customer_scd2),
        ("Sales.SalesPerson", etl_mod.extract_salespeople, etl_mod.load_dim_salesperson_scd2),
        ("Sales.SalesTerritory", etl_mod.extract_territories, etl_mod.load_dim_territory),
        ("Sales.SpecialOffer", etl_mod.extract_promotions, etl_mod.load_dim_promotion),
        ("Purchasing.ShipMethod", etl_mod.extract_ship_methods, etl_mod.load_dim_ship_method),
    ]

    for table_name, extract_fn, load_fn in dimension_steps:
        etl_mod.run_step(dw_engine, table_name, extract_fn, load_fn, src_engine, force_full=force_full)


def _run_fact_sales(**context):
    force_full = bool((context.get("dag_run").conf or {}).get("full", False)) if context.get("dag_run") else False
    src_engine, dw_engine = etl_mod.get_engines()

    etl_mod.run_step(
        dw_engine,
        "Sales.SalesOrderHeader_Detail",
        etl_mod.extract_sales,
        etl_mod.load_fact_sales,
        src_engine,
        force_full=force_full,
    )


default_args = {
    "owner": "bruno",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="etl_incremental_adventureworks_dw",
    description="ETL incremental AdventureWorks (OLTP) -> Data Warehouse PostgreSQL (Star Schema)",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["olap", "etl", "adventureworks", "dw"],
) as dag:
    carregar_dimensoes = PythonOperator(
        task_id="carregar_dimensoes",
        python_callable=_run_dimensions,
    )

    carregar_fato_vendas = PythonOperator(
        task_id="carregar_fato_vendas",
        python_callable=_run_fact_sales,
    )

    carregar_dimensoes >> carregar_fato_vendas