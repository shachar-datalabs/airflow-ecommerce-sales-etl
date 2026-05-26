from datetime import datetime, timedelta
import time
import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator


default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 8, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}


def extract_sales_data():
    sales_data = pd.read_csv('/tmp/source_data/sales_data.csv')
    return sales_data.to_json()


def transform_sales_data(ti):
    time.sleep(3)

    sales_json = ti.xcom_pull(task_ids='extract_sales_data')
    sales_data = pd.read_json(sales_json)

    sales_data['order_date'] = pd.to_datetime(sales_data['order_date'])
    sales_data['total_revenue'] = sales_data['quantity'] * sales_data['price']

    product_stats = sales_data.groupby('product').agg({
        'quantity': 'sum',
        'total_revenue': 'sum'
    }).reset_index()

    return product_stats.to_json()


def load_data(ti):
    sales_json = ti.xcom_pull(task_ids='transform_sales_data')
    sales_data = pd.read_json(sales_json)

    output_file = '/tmp/target_data/transformed_sales_data.csv'
    sales_data.to_csv(output_file, index=False)


def validate_sales_data():
    output_file = '/tmp/target_data/transformed_sales_data.csv'

    sales_data = pd.read_csv(output_file)

    if sales_data.empty:
        raise ValueError('Validation failed: output file is empty')

    required_columns = ['product', 'quantity', 'total_revenue']
    missing_columns = [col for col in required_columns if col not in sales_data.columns]

    if missing_columns:
        raise ValueError(f'Validation failed: missing columns: {missing_columns}')

    print('Validation passed successfully')
    print(sales_data)

with DAG(
    dag_id='ecommerce_sales_pipeline',
    default_args=default_args,
    schedule_interval='0 0 * * *',
    catchup=False,
) as dag:

    extract_task = PythonOperator(
        task_id='extract_sales_data',
        python_callable=extract_sales_data,
    )

    transform_task = PythonOperator(
        task_id='transform_sales_data',
        python_callable=transform_sales_data,
    )

    load_task = PythonOperator(
        task_id='load_sales_data',
        python_callable=load_data,
    )

    validate_task = PythonOperator(
        task_id='validate_sales_data',
        python_callable=validate_sales_data,
    )

    extract_task >> transform_task >> load_task >> validate_task
