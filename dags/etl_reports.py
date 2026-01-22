# ═══════════════════════════════════════════════════════════════════════
# TEAM 1 - PHASE 5: ETL REPORTS DAG
# Tasks: T0023-T0027 (Sprint 5)
# ═══════════════════════════════════════════════════════════════════════

"""
etl_reports.py - Reports Generation Pipeline

TASKS IMPLEMENTED:
- T0023: Build master DAG to trigger all pipelines
- T0025: Multi-DAG dependency management (waits for ALL tables)
- T0026: Backfill & catchup features (catchup=False for reports)
- T0027: DAG failure handling strategy (retries, email alerts)

Pipeline: Wait for all tables → Generate Reports
Schedule: Manual trigger only
Dependencies: ALL table DAGs must complete successfully
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.external_task import ExternalTaskSensor

import sys
sys.path.insert(0, '/opt/airflow/scripts')

from dag_base import (
    DEFAULT_ARGS, START_DATE,
    send_success_email, send_failure_email,
    send_success_slack, send_failure_slack,
    rollback_processed_files,
    DATA_REPORTS
)

# ========================================
# UTILITY FUNCTIONS
# ========================================

def get_latest_execution_date(dt, dag_id):
    """Get the latest successful execution date for a DAG"""
    from airflow.models import DagRun
    from airflow.utils.state import DagRunState

    # Find the most recent successful run
    latest_run = DagRun.find(
        dag_id=dag_id,
        state=DagRunState.SUCCESS
    )

    if latest_run:
        return max(run.execution_date for run in latest_run)
    else:
        # If no successful run, use the provided date
        return dt

# ========================================
# REPORT GENERATION FUNCTIONS
# ========================================

def generate_all_reports(**context):
    """Generate all business intelligence reports"""
    import pandas as pd
    from pathlib import Path

    # Load cleaned data
    data_dir = Path('/opt/airflow/data/processed')
    cleaned_tables = {}

    try:
        cleaned_tables['customers'] = pd.read_csv(data_dir / 'customers_cleaned.csv')
        cleaned_tables['sales'] = pd.read_csv(data_dir / 'sales_cleaned.csv')
        cleaned_tables['products'] = pd.read_csv(data_dir / 'products_cleaned.csv')
        cleaned_tables['stores'] = pd.read_csv(data_dir / 'stores_cleaned.csv')
        cleaned_tables['exchange_rates'] = pd.read_csv(data_dir / 'exchange_rates_cleaned.csv')
    except Exception as e:
        print(f"Error loading cleaned data: {e}")
        raise

    from ReportGenerator import generate_all_reports

    result = generate_all_reports(cleaned_tables)

    print(f"Reports generated: {result['reports_generated']}")
    print(f"Output files: {result['output_files']}")


# ========================================
# DAG DEFINITION
# ========================================

with DAG(
    dag_id='etl_reports',
    default_args={
        **DEFAULT_ARGS,
        'on_failure_callback': [send_failure_email, send_failure_slack],
    },
    description='Report Generation Pipeline (waits for all tables)',
    start_date=START_DATE,
    schedule_interval=None,  # Disabled for testing - manual trigger only
    catchup=False,
    max_active_runs=1,
    tags=['team1', 'etl', 'reports'],
) as dag:

    start = EmptyOperator(task_id='start')

    # ========================================
    # Team 1 - T0025: Multi-DAG Dependency Management
    # (5 ExternalTaskSensors - wait for ALL table DAGs)
    # ========================================

    # Sensor configuration for testing - look for latest successful run
    # Using execution_date_fn to find the most recent successful run
    sensor_timeout = 7200  # 2 hours
    sensor_poke = 30  # Check every 30 seconds

    # Wait for all table DAGs to complete
    wait_for_customers = ExternalTaskSensor(
        task_id='wait_for_customers',
        external_dag_id='etl_customers',
        external_task_id='end',
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        execution_date_fn=lambda dt: get_latest_execution_date(dt, 'etl_customers'),
        timeout=sensor_timeout,
        poke_interval=sensor_poke,
        mode='reschedule',
    )

    wait_for_products = ExternalTaskSensor(
        task_id='wait_for_products',
        external_dag_id='etl_products',
        external_task_id='end',
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        execution_date_fn=lambda dt: get_latest_execution_date(dt, 'etl_products'),
        timeout=sensor_timeout,
        poke_interval=sensor_poke,
        mode='reschedule',
    )

    wait_for_stores = ExternalTaskSensor(
        task_id='wait_for_stores',
        external_dag_id='etl_stores',
        external_task_id='end',
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        execution_date_fn=lambda dt: get_latest_execution_date(dt, 'etl_stores'),
        timeout=sensor_timeout,
        poke_interval=sensor_poke,
        mode='reschedule',
    )

    wait_for_exchange_rates = ExternalTaskSensor(
        task_id='wait_for_exchange_rates',
        external_dag_id='etl_exchange_rates',
        external_task_id='end',
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        execution_date_fn=lambda dt: get_latest_execution_date(dt, 'etl_exchange_rates'),
        timeout=sensor_timeout,
        poke_interval=sensor_poke,
        mode='reschedule',
    )

    wait_for_sales = ExternalTaskSensor(
        task_id='wait_for_sales',
        external_dag_id='etl_sales',
        external_task_id='end',
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        execution_date_fn=lambda dt: get_latest_execution_date(dt, 'etl_sales'),
        timeout=sensor_timeout,
        poke_interval=sensor_poke,
        mode='reschedule',
    )

    generate_reports = PythonOperator(
        task_id='generate_reports',
        python_callable=generate_all_reports,
        provide_context=True,
    )

    # Rollback tasks (triggered on failure) - remove generated reports
    rollback_reports = PythonOperator(
        task_id='rollback_reports',
        python_callable=rollback_processed_files,
        op_kwargs={'file_path': DATA_REPORTS},
        provide_context=True,
        trigger_rule='one_failed',
    )

    end = EmptyOperator(
        task_id='end',
        on_success_callback=[send_success_email, send_success_slack],
    )

    # Dependency chain
    start >> [
        wait_for_customers,
        wait_for_products,
        wait_for_stores,
        wait_for_exchange_rates,
        wait_for_sales
    ] >> generate_reports >> end

    # Rollback task runs on failure
    generate_reports >> rollback_reports
