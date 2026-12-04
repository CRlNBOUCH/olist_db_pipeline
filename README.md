<div align="center">

# Olist E-Commerce ELT Pipeline

**From raw marketplace CSVs to analytics-ready data marts: AWS S3 → Snowflake → dbt, orchestrated by Airflow**

![AWS S3](https://img.shields.io/badge/AWS_S3-569A31?style=flat-square&logo=amazons3&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?style=flat-square&logo=snowflake&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-FF694B?style=flat-square&logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow_3-017CEE?style=flat-square&logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat-square&logo=docker&logoColor=white)
![Power BI](https://img.shields.io/badge/Power_BI-F2C811?style=flat-square&logoColor=black)

</div>

---

## Overview

[Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) is a Brazilian marketplace that connects small sellers to customers. Its public dataset holds about **100K orders (2016–2018)** spread across **9 relational tables**: orders, items, payments, reviews, customers, sellers, products, geolocation and category translations.

This project builds a production-style ELT pipeline on top of that data. Raw files land in **S3**, they're loaded into **Snowflake**, **dbt** models them into a star schema and business marts, and **Airflow** runs the whole flow. The marts answer four business questions:

| Question | Mart |
|---|---|
| Who are our best customers, and who have we lost? | `mart_customer_ltv` |
| Which sellers are reliable and high-value? | `mart_seller_performance` |
| Which product categories drive revenue and satisfaction? | `mart_product_category_performance` |
| How do customers prefer to pay? | `mart_payment_behavior` |

---

## Architecture

<p align="center">
  <img src="docs/architecture.jpg" width="100%" alt="Pipeline architecture: S3 → Snowflake (bronze / silver / gold) → Power BI, orchestrated by Airflow in Docker"/>
</p>

| Layer | Snowflake schema | Built by | Materialization | Purpose |
|---|---|---|---|---|
| **Bronze** | `RAW` | `COPY INTO` from S3 | tables (all `STRING`) | Exact copy of the source files |
| **Silver** | `DBT_STAGING` | dbt | views | Type casting, de-duplication, light cleaning |
| **Silver** | `DBT_ANALYTICS` | dbt | tables | Star schema: 3 facts + 5 dimensions |
| **Gold** | `DBT_REPORTING` | dbt | tables | Business-level marts consumed by Power BI |

---

## How the pipeline runs

The Airflow DAG `olist_pipeline` runs daily and chains four tasks:

```
wait_for_s3_files  ──▶  run_ingestion  ──▶  dbt_run  ──▶  dbt_test
   (S3KeySensor)        (PythonOperator)    (BashOperator)  (BashOperator)
```

1. **`wait_for_s3_files`** waits until all 9 source CSVs exist under `s3://<bucket>/raw/`. It runs in `reschedule` mode, so it frees its worker slot between checks instead of blocking it.
2. **`run_ingestion`** runs `ingestion/staging_script.py`, which executes one `COPY INTO` per table from an external Snowflake stage. A **storage integration** backed by an IAM role gives Snowflake access to the bucket, so no AWS keys are stored in Snowflake.
3. **`dbt_run`** builds staging, then the star schema, then the marts, in dependency order.
4. **`dbt_test`** runs 110+ data tests. If any test fails, the run is marked failed.

Airflow 3 runs in Docker Compose as five services: `postgres` (metadata DB), `airflow-init`, `airflow-api-server`, `airflow-scheduler` and `airflow-dag-processor`. The dbt project and the ingestion scripts are mounted into the scheduler container.

---

## Data model

The analytics layer is a **star schema** centred on order items.

<p align="center">
  <img src="docs/star_schema.png" width="85%" alt="Star schema"/>
</p>

| Table | Grain | Notes |
|---|---|---|
| `fact_orders` | one row per **order item** (`order_id`, `order_item_id`) | prices, freight, 5 role-playing date keys, `delivery_delay_days` |
| `fact_payments` | one row per **payment** (`order_id`, `payment_sequential`) | an order can be split across several payment methods |
| `fact_reviews` | one row per **review** | de-duplicated in staging with `QUALIFY ROW_NUMBER()` |
| `dim_customers` / `dim_sellers` | one row per id | enriched with average lat/long per zip-code prefix |
| `dim_products` | one row per product | category names translated from Portuguese to English |
| `dim_payment_type` | one row per payment method | surrogate key generated with `ROW_NUMBER()` |
| `dim_date` | one row per day | generated with Snowflake `GENERATOR`; `YYYYMMDD` integer key via the `to_date_key` macro |

```mermaid
flowchart LR
    RAW[(RAW sources)] --> STG[stg_* views]
    STG --> D[dim_customers · dim_sellers · dim_products · dim_payment_type · dim_date]
    STG --> F[fact_orders · fact_payments · fact_reviews]
    D --> M[mart_customer_ltv · mart_seller_performance · mart_product_category_performance · mart_payment_behavior]
    F --> M
    M --> PBI[Power BI]
```

---

## Data quality

Before modelling, every raw column was profiled for null rates and casting failures. The findings and the decisions they led to are documented in [`docs/data_profiling.md`](docs/data_profiling.md). Highlights:

- **Bronze keeps everything as `STRING`.** All casting happens in staging with `TRY_CAST` / `TRY_TO_DECIMAL` / `TRY_TO_TIMESTAMP`, so one malformed value can't break a load.
- **610 products** are missing all four descriptive fields together. They're kept because they're real products that still have weight and dimensions, and they're labelled `Uncategorized` in the marts.
- **No imputation and no dropped rows.** Nulls stay `NULL` and are filtered only where a metric needs it.

These findings are enforced as **dbt tests**:
- `unique` / `not_null` on every key
- `relationships` between every fact and its dimensions
- `accepted_values` on statuses, review scores and payment types
- a singular test asserting the `(order_id, order_item_id)` grain of order items

Primary and foreign keys are also declared in Snowflake through `post_hook`s, which documents the model for BI tools.

---

## Business marts

| Mart | Grain | Key metrics |
|---|---|---|
| `mart_customer_ltv` | customer (`customer_unique_id`) | lifetime value, order count, first/last order, days since last order, on-time vs late deliveries, average review, **churn flag** (no order in 180 days) |
| `mart_seller_performance` | seller | revenue, average item price, late vs on-time deliveries, average review, top category, active months |
| `mart_product_category_performance` | product category | revenue, units sold, freight-to-price ratio, average review, average delivery delay |
| `mart_payment_behavior` | customer | preferred payment method, spend per method, installment usage, voucher usage |

A prototype Power BI report (`project_dashboard.pbix`) is built on `mart_customer_ltv`.

---

## Project structure

```
olist_db_pipeline/
├── airflow/dags/olist_pipeline.py     # 4-task DAG: sensor → ingestion → dbt run → dbt test
├── ingestion/
│   ├── S3_bucket_setup.sql            # storage integration, file format, external stage
│   └── staging_script.py              # COPY INTO for the 9 raw tables
├── dbt/olist_db_proj/
│   ├── models/
│   │   ├── staging/                   # 10 stg_* views + source definitions
│   │   ├── analytics/                 # star schema (3 facts, 5 dims)
│   │   └── marts/                     # 4 business marts
│   ├── macros/to_date_key.sql
│   ├── tests/stg_order_items_grain.sql
│   └── profiles.yml                   # reads credentials from environment variables
├── docs/                              # architecture, star schema, raw schema, profiling notes
├── reference/                         # manual SQL from the exploration phase (pre-dbt)
├── docker-compose.yml                 # Airflow 3 (5 services) + Postgres
├── Dockerfile                         # Airflow image + Snowflake provider + dbt-snowflake
└── project_dashboard.pbix             # Power BI prototype
```

---

## Getting started

### Prerequisites
- Docker & Docker Compose
- A Snowflake account (the free trial is enough)
- An AWS account with an S3 bucket
- The [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

### 1. Set up Snowflake and S3
1. Create the database, the `RAW` schema and the raw tables with `reference/creating_tables.sql`.
2. In AWS, create an IAM role that Snowflake can assume, with read access to your bucket.
3. Run `ingestion/S3_bucket_setup.sql`, using your own role ARN and bucket name. Then run `DESCRIBE INTEGRATION` and copy the returned external ID into the IAM role's trust policy.
4. Upload the 9 CSVs to `s3://<your-bucket>/raw/`.

### 2. Configure environment variables
Create a `.env` file at the project root. It's git-ignored.

```env
SNOWFLAKE_USER=
SNOWFLAKE_PASSWORD=
SNOWFLAKE_ACCOUNT=
SNOWFLAKE_DATABASE=OLIST_DB
SNOWFLAKE_ROLE=
SNOWFLAKE_WAREHOUSE=
AWS_ACCESS_KEY_ID=
AWS_SECRET_ACCESS_KEY=
AWS_DEFAULT_REGION=
```

### 3. Run it
```bash
docker compose up -d --build
```
Open the Airflow UI at **http://localhost:8080**, enable the `olist_pipeline` DAG and trigger it. The generated admin password is written to `airflow/simple_auth_manager_passwords.json.generated`.

To run dbt on its own:
```bash
cd dbt/olist_db_proj
dbt run  --profiles-dir .
dbt test --profiles-dir .
```

---

## Design decisions

- **ELT, not ETL.** Raw data goes into the warehouse unchanged, and every transformation is versioned SQL in dbt. Any table can be rebuilt from bronze.
- **Views for staging, tables for analytics and marts.** Staging stays cheap and always reflects the raw data, while the layers that BI tools query are materialized for speed.
- **Customers analysed by `customer_unique_id`.** Olist issues a new `customer_id` for every order, so lifetime value and churn are computed on the unique id.
- **Storage integration instead of access keys.** Snowflake reads S3 through an IAM role, so no long-lived AWS credentials are stored in the warehouse.
- **Idempotent loads.** `COPY INTO` keeps load metadata and skips files it has already loaded, so daily reruns don't duplicate raw rows.


---

<div align="center">
<sub>Built by <a href="https://github.com/CRlNBOUCH">Yassir Lagnaoui</a></sub>
</div>
