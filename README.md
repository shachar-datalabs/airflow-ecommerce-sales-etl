# Ecommerce Sales Pipeline

This project is a local Apache Airflow exercise that runs an ecommerce sales data pipeline with Docker Compose. The DAG extracts raw sales data, transforms it into product-level revenue metrics, writes the transformed dataset to a target CSV file, and validates the final output.

## Pipeline Overview

The active DAG is `ecommerce_sales_pipeline`.

Task flow:

```text
extract_sales_data -> transform_sales_data -> load_sales_data -> validate_sales_data
```

The active DAG file is:

```text
airflow_data/dags/ecommerce_sales_pipeline.py
```

## Airflow DAG Success

![Airflow DAG Success](assets/dag.png)

## What The DAG Does

- Reads source sales data from `/tmp/source_data/sales_data.csv`.
- Converts order dates and calculates `total_revenue`.
- Aggregates sales by product.
- Writes the transformed output to `/tmp/target_data/transformed_sales_data.csv`.
- Validates that the output file is not empty and includes the required columns:
  - `product`
  - `quantity`
  - `total_revenue`

## Local Runtime

Airflow runs locally using Docker Compose. Runtime logs, Python cache files, backup files, virtual environments, and local IDE files are excluded from version control through `.gitignore`.

## Validation

The validation task can be tested from the project root with:

```powershell
docker compose exec airflow-worker airflow tasks test ecommerce_sales_pipeline validate_sales_data 2026-05-26
```
