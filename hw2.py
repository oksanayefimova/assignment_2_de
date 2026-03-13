from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sdk import Variable
from datetime import datetime
import pandas as pd
import duckdb
import pymysql
import json


MYSQL_CONFIG = {
    "host": "host.docker.internal",
    "user": "root",
    "password": "YourNewPassword123!",
    "database": "call_center",
    "port": 3306
}

DUCKDB_PATH = "/usr/local/airflow/data/calls_data.duckdb"


def detect_new_calls(data_interval_start):
    conn = pymysql.connect(**MYSQL_CONFIG)
    data_interval_end = data_interval_start.add(hours=1)
    print("DATA INTERVAL: ", data_interval_start, data_interval_end)
    query = f"SELECT call_id FROM calls WHERE call_time > '{data_interval_start}' and call_time < '{data_interval_end}'"
    with conn.cursor() as cursor:
        cursor.execute(query)
        output = cursor.fetchall()
    call_ids = [row[0] for row in output]
    conn.close()
    print('Extracting from mysql done. Number of calls: ', len(call_ids))
    return call_ids

def load_telephony_details(ti):
    call_ids = ti.xcom_pull(task_ids='detect_new_calls')
    additional_data = []
    for id in call_ids:
        with open(f'/usr/local/airflow/data/call_data/call_{id}.json', "r") as f:
            json_data = json.load(f)
            if 'call_id' not in json_data or 'duration_sec' not in json_data or 'short_description' not in json_data or json_data['duration_sec'] <= 0:
                print(f'skip {id}')
                continue
            additional_data.append(json_data)
    print(f"{len(additional_data)} telephony details loaded")
    return additional_data


def transform_and_load_duckdb(ti):
    additional = ti.xcom_pull(task_ids='load_telephony_details')
    call_ids = tuple(ti.xcom_pull(task_ids='detect_new_calls'))
    conn = pymysql.connect(**MYSQL_CONFIG)
    df_add = pd.DataFrame.from_dict(additional)
    if len(call_ids) == 0:
        return print("No new calls found")
    query = (f"""
    SELECT c.call_id,
           c.employee_id,
           e.full_name,
           e.role,
           e.hire_date,
           c.call_time,
           c.phone,
           c.direction,
           c.status
    FROM calls c 
    INNER JOIN employees e 
    ON c.employee_id = e.employee_id
    WHERE call_id in {call_ids}
    """)
    df = pd.read_sql(query, conn)
    if 'call_id' not in df.columns or 'call_id' not in df_add.columns:
        raise KeyError(f"Missing call_id! MySQL cols: {df.columns}, JSON cols: {df_add.columns}")
    df_final = pd.merge(df, df_add, on='call_id')
    conn.close()
    conn_duck = duckdb.connect(DUCKDB_PATH)
    conn_duck.execute("""
            create table if not exists call_info (
            call_id int primary key,
            employee_id int,
            full_name varchar(100),
            role varchar(50),
            hire_date date,
            call_time datetime,
            phone varchar(13),
            direction varchar(50),
            status varchar(11),
            duration_sec double, 
            short_description varchar(200)
            )
        """)
    conn_duck.execute(f'''INSERT OR REPLACE INTO call_info SELECT * FROM df_final''')
    conn_duck.close()
    print("Transformed data inserted into DuckDB.")


default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 3, 11),
    "catchup": False
}

dag = DAG(
    "hw2_dag",
    default_args=default_args,
    schedule="@hourly",
    catchup=False,
)


detect_new_calls = PythonOperator(
    task_id="detect_new_calls",
    python_callable=detect_new_calls,
    dag=dag
)

load_telephony_details = PythonOperator(
    task_id="load_telephony_details",
    python_callable=load_telephony_details,
    dag=dag
)

transform_and_load_duckdb = PythonOperator(
    task_id="transform_and_load_duckdb",
    python_callable=transform_and_load_duckdb,
    dag=dag
)

detect_new_calls >> load_telephony_details >> transform_and_load_duckdb