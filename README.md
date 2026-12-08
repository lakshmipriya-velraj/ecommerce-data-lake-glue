# E-Commerce Data Lake on AWS (PySpark + AWS Glue)

A batch data pipeline that turns raw e-commerce CSV files into analytics-ready tables.
Raw data lands in Amazon S3, an AWS Glue (PySpark) job cleans and models it into partitioned
Parquet, the tables are registered in the Glue Data Catalog, and the results are queried with
Amazon Athena. A failed job sends an email alert.

**Stack:** Python 3.11 · PySpark 3.5.6 · AWS Glue 5.1 · Amazon S3 · Glue Data Catalog · Amazon Athena · EventBridge · SNS · IAM · CloudWatch · pytest

**Dataset:** [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) on Kaggle (about 100,000 orders from 2016 to 2018). The data is not stored in this repository. Check the dataset's license terms on Kaggle before reuse.

---

## Architecture

```mermaid
flowchart LR
    A[Raw CSV files<br/>S3 raw/] --> B[AWS Glue job<br/>PySpark]
    B --> C[Clean zone<br/>S3 clean/ Parquet]
    C --> B
    B --> D[Curated zone<br/>S3 curated/<br/>partitioned Parquet]
    D --> E[Glue Data Catalog<br/>olist_lake database]
    E --> F[Amazon Athena<br/>SQL queries]
    B -. job FAILED / TIMEOUT .-> G[EventBridge rule]
    G --> H[SNS email alert]
```

The same transformation logic also runs locally with PySpark on a laptop, so it can be developed and checked before it is run in AWS.

---

## How the data is organized: three zones

| Zone | S3 prefix | What it holds | Promise |
|---|---|---|---|
| **Raw** | `raw/` | The 9 original CSV files, never edited | The source of truth. Everything else can be rebuilt from it |
| **Clean** | `clean/` | 8 tables with explicit types, fixed column names and data quality rules applied, stored as Parquet | Each table is correct on its own |
| **Curated** | `curated/` | 2 joined fact tables, partitioned by order year and month | Business-ready and safe to query |

Keeping the zones separate means a bug can be traced to one stage, the raw data is always available to rebuild from, and analysts only touch the curated tables.

---

## What the pipeline does

### 1. Raw to clean (one table at a time)

- **Explicit schemas.** Every column has a declared type (timestamps, doubles, integers) instead of letting Spark guess. Schema inference reads the file twice and can guess wrong.
- **Multi-line CSV handling.** Review comments contain line breaks and quotes. The reader uses `multiLine` and an escape character so one review stays one row.
- **Fixed column names.** The source misspells `product_name_lenght` and `product_description_lenght`. They are renamed to `length`.
- **Category translation.** Product categories are in Portuguese. They are joined with the translation table to get English names. Two categories (`pc_gamer` and `portateis_cozinha_e_preparadores_de_alimentos`) are missing from that table, so they are added by hand (71 rows become 73). Products with no category at all are labeled `unknown` rather than dropped.
- **One review per order.** Some orders have several review rows. The latest review (by answer timestamp) is kept, which reduces 99,224 rows to 98,673.
- **Parquet output.** Columnar and typed, smaller and faster to query than CSV.

### 2. Clean to curated (combine tables for a purpose)

Two tables, each with a clearly stated grain (what one row means):

| Table | Grain | Contents |
|---|---|---|
| `fact_orders` | one row per order | Customer, status, dates, item totals, payment totals, review score, `delivery_days`, `is_late` |
| `fact_order_items` | one row per order item | Order, customer, product English category, seller, price, freight, `item_total` |

**Avoiding fan-out.** An order can have several items and several payments. Joining them directly onto orders would multiply rows and double count revenue. So items and payments are **summarized per order first**, then joined. For payments, the summary keeps the total, the number of payments, the highest installment count and the payment type of the first payment.

**Verification built into the job.** After building the tables the job asserts that:
- `fact_orders` has exactly as many rows as orders (99,441),
- `fact_order_items` has exactly as many rows as order items (112,650),
- total item revenue in `fact_order_items` equals total item revenue in the clean zone.

If a join ever duplicated or lost rows, the job would fail instead of writing wrong numbers.

**Delivery metrics.** `delivery_days` is the number of days from purchase to delivery, and `is_late` compares the delivery date with the estimated date. Both stay empty for orders that were never delivered, instead of being filled with a made-up value.

**Partitioning.** The curated tables are written as Parquet partitioned by `order_year` and `order_month`. A query for one month reads only that folder.

### 3. Catalog and query

The two curated tables are registered in the Glue Data Catalog (`olist_lake` database) with the SQL in [`sql/athena_tables.sql`](sql/athena_tables.sql) and queried with Athena.

### 4. Alerting

An EventBridge rule watches the Glue job for the states `FAILED`, `TIMEOUT` and `ERROR` and publishes to an SNS topic, which emails the job name, state and run ID. The alert was tested by deliberately pointing the job at a bucket that does not exist. See [`infra/glue-failure-alert.md`](infra/glue-failure-alert.md).

---

## Data quality findings

Profiling the raw data (`src/profile_data.py`) before writing any cleaning rules showed:

| Finding | Handling |
|---|---|
| Orders without approval, carrier or delivery dates (160 / 1,783 / 2,965 rows) | Expected for orders that were not delivered. Kept as empty values |
| 610 products with no category, name length, description length or photo count | Kept, category labeled `unknown` |
| 13 products in two categories missing from the translation table | Translations added |
| 551 extra review rows (99,224 rows for 98,673 orders) | Latest review per order kept |
| Orders with split payments (103,886 payment rows for 99,440 orders) | Payments summarized per order before joining |
| 1 order with no payment row | Kept, payment totals stay empty |
| Orphan check: items without an order or product, orders without a customer | None found (all keys join) |
| Data coverage | Sparse in 2016, effectively complete from January 2017, delivered orders end in August 2018 |

---

## Results

| Check | Result |
|---|---|
| Delivered orders | 96,478 |
| Total item revenue on delivered orders | about 13.22 million |
| Local run vs Athena | Identical order counts and revenue |
| Glue job run | 2 minutes 6 seconds on 2 G.1X workers, 0.07 DPU-hours (about 3 cents) |
| January 2018 orders (all statuses) | 7,269 |
| Athena, filter on partition columns (`order_year`, `order_month`) | No data scanned (answered from the matching folder) |
| Athena, filter on the raw timestamp column | 844.22 KB scanned |

Example insights from the curated tables: monthly orders grow from a few hundred in early 2017 to roughly 6,000 to 7,000 a month through 2018, with a spike in November 2017. Late deliveries are about 6% in São Paulo state versus about 13.5% in Rio de Janeiro and 14% in Bahia.

<!-- Add your screenshots to docs/images/ with these names, or delete these lines -->
![Glue job run succeeded](docs/images/glue-job-succeeded.png)
![Athena monthly revenue](docs/images/athena-monthly-revenue.png)
![Athena partition pruning](docs/images/athena-partition-scan.png)
![Failure alert email](docs/images/failure-alert-email.png)

---

## Project structure

```
.
├── glue/
│   └── olist_lake_job.py        # AWS Glue job: raw -> clean -> curated
├── src/
│   ├── explore_raw.py           # print schema and sample rows of every raw table
│   ├── profile_data.py          # data quality profiling
│   ├── clean_zone.py            # local raw -> clean
│   ├── curated_zone.py          # local clean -> curated
│   ├── analytics_demo.py        # example queries on the curated tables
│   ├── check_totals.py          # totals used to compare local vs Athena
│   ├── smoke_test.py            # checks the local Spark setup
│   └── transforms.py            # transformation rules as testable functions
├── tests/                       # pytest tests for transforms.py
├── sql/
│   └── athena_tables.sql        # database and table definitions
├── infra/
│   └── glue-failure-alert.md    # EventBridge to SNS alert design
└── data/                        # raw and generated data, not committed
```

---

## Running it

### Locally (Windows)

Requirements: Python 3.11, Java 17 (set `JAVA_HOME`), and on Windows the `winutils.exe` and `hadoop.dll` files for Hadoop 3.3.x with `HADOOP_HOME` set (see Challenges below).

```
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
pip install pyspark==3.5.6 pandas pyarrow pytest

# put the Olist CSV files in data/raw/
python src/profile_data.py
python src/clean_zone.py
python src/curated_zone.py
python src/analytics_demo.py
python -m pytest -v
```

### On AWS

1. Create an S3 bucket and upload the CSVs to `raw/`.
2. Create an IAM role for Glue with the `AWSGlueServiceRole` managed policy plus a policy limited to that bucket.
3. Create a Glue job (Spark, Glue 5.1, G.1X, 2 workers, 15 minute timeout, no retries) from `glue/olist_lake_job.py` and set the job parameter `--BUCKET` to the bucket name.
4. Run the job. It writes `clean/` and `curated/` to the same bucket.
5. In the Athena query editor, set a query result location and run `sql/athena_tables.sql`, then `MSCK REPAIR TABLE` for each table.

---

## Design decisions

- **Why Parquet and partitions.** Parquet stores data by column, so a query reads only the columns it needs. Partitioning by year and month lets a one-month query read one folder. Athena charges by data scanned, so both reduce cost.
- **Why pre-aggregate before joining.** One-to-many tables (items, payments) multiply rows when joined directly. Summarizing them per order first keeps the grain of `fact_orders` at one row per order.
- **Why assertions in the job.** Row counts and revenue are checked after the joins, so a wrong join fails loudly instead of producing quietly wrong numbers.
- **Why explicit schemas.** They make the job deterministic, avoid a second read of each file and make type problems visible.
- **Why SQL DDL instead of a crawler.** The table definitions are written by hand, so column types are exactly as intended and there is no crawler cost.
- **Why small, capped Glue runs.** Minimum workers, a 15 minute timeout and no retries keep a mistake from becoming a large bill.

---

## Challenges and fixes

- **Writing Parquet on Windows failed** with `HADOOP_HOME and hadoop.home.dir are unset`. Reading worked, but Hadoop's file layer needs two Windows helper files for writes. Fixed by adding `winutils.exe` and `hadoop.dll` matching Hadoop 3.3.x and setting `HADOOP_HOME` and `PATH`.
- **Spark could not find Java** in new terminals. The `JAVA_HOME` variable was not visible to terminals that started before it was saved. Fixed by saving it as a user environment variable and fully restarting the editor.
- **Local and cloud versions had to match.** Glue 5.1 runs Spark 3.5.6, Python 3.11 and Java 17, so the local environment uses the same versions to avoid surprises.
- **Reviews broke into extra rows** when read as plain CSV, because comments contain line breaks and quotes. Fixed with the `multiLine` and `escape` options.
- **Revenue could have been double counted** by joining items and payments directly. Fixed by summarizing both per order first and asserting totals.

---

## Limitations and possible improvements

- Batch processing run on demand. It is not scheduled and not streaming.
- The transformation rules are unit tested in `src/transforms.py`. The local scripts and the Glue job contain the same logic written inline, so merging them into one shared module is a natural improvement.
- Tables are defined with SQL DDL. A crawler or job-level catalog updates would handle schema changes automatically.
- The dataset is small (about 120 MB), so the performance benefits of partitioning are shown by scan size rather than by speed.

