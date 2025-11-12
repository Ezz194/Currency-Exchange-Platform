from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.hooks.mysql_hook import MySqlHook
from airflow.operators.email import EmailOperator
import pandas as pd
import requests

# === CONFIG ===
API_URL = 'https://api.exchangerate.host/live'
PARAMS = {'access_key': 'af94ed251f152de8acccebd081dc8c35'}

MYSQL_CONN_ID = 'mysql_exchange_connection'
CURRENT_TABLE = 'exchange_rates_current'
HISTORICAL_TABLE = 'exchange_rates_history'


def fetch_exchange_rates(ti, **kwargs):
    """Fetch live exchange rates and push to XCom."""
    response = requests.get(API_URL, params=PARAMS)
    data = response.json()

    # Validate response
    if not data or not data.get("quotes"):
        raise ValueError("API request failed or returned no data")

    df = (
        pd.DataFrame(list(data["quotes"].items()), columns=["pair", "rate"])
        .assign(
            source=lambda d: d['pair'].str[:3],
            target=lambda d: d['pair'].str[3:],
            timestamp=int(data['timestamp'])
        )
    )

    # Push data and HTML version to XCom
    ti.xcom_push(key='exchange_data', value=df.to_dict(orient='records'))
    presented_df = df[['source', 'target', 'rate']]
    presented_df['rate'] = presented_df['rate'].round(3)
    ti.xcom_push(key='df_html', value=presented_df.to_html(index=False))


def insert_exchange_data_into_mysql(ti, **kwargs):
    """Insert exchange rate data into MySQL tables."""
    exchange_data = ti.xcom_pull(task_ids='fetch_exchange_rates', key='exchange_data')
    if not exchange_data:
        raise ValueError("No exchange rate data found in XCom.")

    mysql_hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
    conn = mysql_hook.get_conn()
    cursor = conn.cursor()

    # Clear current table
    cursor.execute(f"TRUNCATE TABLE {CURRENT_TABLE}")

    # Insert into current table
    insert_current_query = f"""
        INSERT INTO {CURRENT_TABLE} (pair, rate, source, target, timestamp)
        VALUES (%s, %s, %s, %s, %s)
    """
    current_values = [
        (
            item['pair'],
            float(item['rate']),
            item['source'],
            item['target'],
            int(item['timestamp'])
        )
        for item in exchange_data
    ]
    cursor.executemany(insert_current_query, current_values)
    conn.commit()

    # Append to historical table
    cursor.executemany(
        f"""INSERT INTO {HISTORICAL_TABLE} (pair, rate, source, target, timestamp)
            VALUES (%s, %s, %s, %s, %s)""",
        current_values
    )
    conn.commit()
    cursor.close()
    conn.close()


def check_ingested(ti, **kwargs):
    """Decide branch based on successful ingestion."""
    exchange_data = ti.xcom_pull(task_ids='fetch_exchange_rates', key='exchange_data')
    if exchange_data:
        return 'email_ingested_task'
    else:
        return 'fail_email_task'


# === EMAIL TASKS ===

html_success_content = """
<h3>The Ingestion has completed successfully 🎉</h3>
<h4>Here is your DataFrame for today's rates:</h4>
{{ ti.xcom_pull(task_ids='fetch_exchange_rates', key='df_html') }}
"""

success_email = EmailOperator(
    task_id="email_ingested_task",
    to=["ezzfarahat@gmail.com"],
    subject="Currency rates Ingestion Succeeded",
    html_content=html_success_content,
)

failure_email = EmailOperator(
    task_id="fail_email_task",
    to=["ezzfarahat@gmail.com", "ahmeddiefallah900@gmail.com"],
    subject="❌ Pipeline Failed",
    html_content="<h3>The pipeline has failed 🚨</h3>",
)


# === DAG Definition ===
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='exchange_rate_mysql_dag',
    default_args=default_args,
    description='Fetch live exchange rates and store in MySQL',
    schedule_interval='@hourly',
    start_date=datetime(2025, 11, 7),
    catchup=False,
    tags=['exchange', 'mysql', 'api'],
) as dag:

    fetch_task = PythonOperator(
        task_id='fetch_exchange_rates',
        python_callable=fetch_exchange_rates,
    )

    insert_to_db_task = PythonOperator(
        task_id='insert_exchange_data_into_mysql',
        python_callable=insert_exchange_data_into_mysql,
    )

    branch_task = BranchPythonOperator(
        task_id='check_if_ingested',
        python_callable=check_ingested,
    )

    # DAG flow
    fetch_task >> branch_task
    branch_task >> success_email >> insert_to_db_task
    branch_task >> failure_email