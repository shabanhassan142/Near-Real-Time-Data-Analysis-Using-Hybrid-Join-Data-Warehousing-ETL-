# Walmart Near-Real-Time Data Warehouse (HYBRIDJOIN)

> **Course:** DS3003 - Data Warehousing & Business Intelligence

A near-real-time **Data Warehouse (DW)** prototype for Walmart retail transactions, built with **Python** and **MySQL**. It streams transactional records, enriches them against customer and product master data using a multi-threaded **HYBRIDJOIN** pipeline, loads the results into a **Star Schema**, and ships with **20 OLAP analytics queries** for business intelligence.

---

## 📋 Table of Contents

1. [Project Overview](#-project-overview)
2. [Key Features](#-key-features)
3. [Data Warehouse Schema](#-data-warehouse-schema)
4. [Prerequisites](#-prerequisites)
5. [Installation & Setup](#-installation--setup)
6. [Project Structure](#-project-structure)
7. [Usage](#-usage)
8. [Duplicate Handling Strategy](#-duplicate-handling-strategy)
9. [OLAP Analytics Queries](#-olap-analytics-queries)
10. [Troubleshooting](#-troubleshooting)
11. [Performance Tuning](#-performance-tuning)
12. [Documentation](#-documentation)
13. [Author & Course Info](#-author--course-info)

---

## 🎯 Project Overview

Retail chains like Walmart generate massive volumes of transactional data that must be integrated with master records (customers, products, stores, suppliers) quickly enough to support timely decision-making.

This project demonstrates an end-to-end near-real-time DW pipeline featuring:

- **Star Schema Architecture** with 5 dimension tables (`*_dim_v2`) and 1 central fact table (`sales_fact_v2`)
- **HYBRIDJOIN Stream Processing** pairing a multi-map hash table (`HS = 10000`) and FIFO queue with partitioned product lookups (`vP = 500`)
- **Multi-Threaded Python ETL** separating stream ingestion from join and database loading
- **Batch Upserts (`BATCH_SIZE = 1000`)** for surrogate key resolution and reduced database round-trips
- **20 Analytical SQL Queries** plus a reusable `STORE_QUARTERLY_SALES` view for BI reporting

---

## ✨ Key Features

- ⭐ **Star Schema Design** — Normalized dimensions with surrogate keys (`*_sk`), foreign keys, and indexes on join/filter columns
- 🔄 **HYBRIDJOIN Algorithm** — Stream-relation join keyed on `Product_ID` with backpressure tracking (`w`) and multi-map handling for duplicate keys in the stream
- 🧵 **Concurrent Processing** — Dedicated threads for reading the transactional stream (`stream_reader`) and executing joins/loads (`hybridjoin`)
- ⚡ **Batched MySQL Loading** — Bulk dimension lookups/inserts and `executemany` fact table loads in chunks of 1,000 rows
- 📊 **20 OLAP Queries** — Revenue trends, customer demographics, MoM/QoQ growth, volatility, seasonality, market basket pairs, `ROLLUP` summaries, and spike/outlier detection
- 👁️ **Reporting View** — Pre-built `STORE_QUARTERLY_SALES` SQL view for fast quarterly store KPIs

---

## 🧱 Data Warehouse Schema

```mermaid
erDiagram
    sales_fact_v2 }o--|| customer_dim_v2 : customer_sk
    sales_fact_v2 }o--|| product_dim_v2 : product_sk
    sales_fact_v2 }o--|| store_dim_v2 : store_sk
    sales_fact_v2 }o--|| supplier_dim_v2 : supplier_sk
    sales_fact_v2 }o--|| date_dim_v2 : date_sk

    sales_fact_v2 {
        int sale_id PK
        varchar order_id
        int customer_sk FK
        int product_sk FK
        int store_sk FK
        int supplier_sk FK
        int date_sk FK
        int quantity
        decimal total_price
    }

    customer_dim_v2 {
        int customer_sk PK
        varchar customer_id UK
        varchar gender
        varchar age_group
        varchar occupation
        varchar city_category
        varchar stay_in_current_city_years
        int marital_status
    }

    product_dim_v2 {
        int product_sk PK
        varchar product_id UK
        varchar product_category
        decimal price
        varchar store_id
        varchar supplier_id
        varchar store_name
        varchar supplier_name
    }

    store_dim_v2 {
        int store_sk PK
        varchar store_id UK
        varchar store_name
    }

    supplier_dim_v2 {
        int supplier_sk PK
        varchar supplier_id UK
        varchar supplier_name
    }

    date_dim_v2 {
        int date_sk PK
        date date UK
        int year
        int month
        int day
    }
```

---

## 📦 Prerequisites

### Software

| Tool            | Version           | Purpose                            |
| --------------- | ----------------- | ---------------------------------- |
| Python          | 3.8+              | ETL pipeline and HYBRIDJOIN script |
| MySQL Server    | 8.0+              | Data warehouse storage & OLAP      |
| MySQL Workbench | Latest (optional) | Visual SQL client & query runner   |

### Python Packages

- **External:** `mysql-connector-python`
- **Standard Library (built-in):** `csv`, `threading`, `time`, `datetime`, `collections`

### Hardware

- **RAM:** 4 GB minimum (recommended for stream buffer, hash table, and master data partitions)
- **Disk Space:** 1 GB+ free
- **CPU:** Dual-core or higher

---

## 🛠️ Installation & Setup

### 1. Clone the Repository

```bash
git clone https://github.com/shabanhassan142/Near-Real-Time-Data-Analysis-Using-Hybrid-Join-Data-Warehousing-ETL-.git
cd Near-Real-Time-Data-Analysis-Using-Hybrid-Join-Data-Warehousing-ETL-
```

### 2. Verify Python & MySQL

```bash
python --version
mysql --version
```

### 3. Install Python Dependencies

```bash
pip install mysql-connector-python
```

Verify the connector works:

```bash
python -c "import mysql.connector; print('mysql-connector-python is ready!')"
```

### 4. Update CSV File Paths in `hybrid.py`

Update the three constants at the top of `hybrid.py` to match where your CSV files are stored locally:

```python
CUSTOMER_CSV = r"path/to/customer_master_data.csv"
PRODUCT_CSV  = r"path/to/product_master_data.csv"
TRANS_CSV    = r"path/to/transactional_data.csv"
```

---

## 📁 Project Structure

```text
warehouse_project/
│
├── db.sql                     # Star schema DDL (database: demo123) + 20 OLAP queries & view
├── hybrid.py                  # Multi-threaded HYBRIDJOIN ETL script
├── customer_master_data.csv   # Customer master dataset (5,891 records)
├── product_master_data.csv    # Product master dataset (3,631 records)
├── transactional_data.csv     # Transactional stream input (~550K records)
├── report.docx                # Full project report (schema, algorithm, learnings)
└── readme.md                  # Project documentation
```

### Dataset Columns

| File                       | Columns                                                                                       |
| -------------------------- | --------------------------------------------------------------------------------------------- |
| `customer_master_data.csv` | `Customer_ID`, `Gender`, `Age`, `Occupation`, `City_Category`, `Stay_In_Current_City_Years`, `Marital_Status` |
| `product_master_data.csv`  | `Product_ID`, `Product_Category`, `price$`, `storeID`, `supplierID`, `storeName`, `supplierName` |
| `transactional_data.csv`   | `orderID`, `Customer_ID`, `Product_ID`, `quantity`, `date`                                    |

---

## 🚀 Usage

### Phase 1: Create the Data Warehouse Schema

`db.sql` creates the `demo123` database, all 5 dimension tables, the `sales_fact_v2` fact table, indexes, foreign keys, and the 20 analytical queries.

> **Tip:** Run only the `CREATE DATABASE`, `USE`, `DROP TABLE`, and `CREATE TABLE` section (lines 1–98) first before running the ETL script, then execute the analytics queries (lines 100+) after data loading completes.

**Option A — MySQL Workbench**
1. Open MySQL Workbench and connect to your MySQL server (default `localhost:3306`).
2. Open `db.sql` via **File → Open SQL Script**.
3. Highlight the schema creation block and click **Execute** (⚡).

**Option B — MySQL CLI**
```bash
mysql -u root -p
```
```sql
SHOW DATABASES;
USE demo123;
SHOW TABLES;
```

Expected tables:
- `customer_dim_v2`
- `product_dim_v2`
- `store_dim_v2`
- `supplier_dim_v2`
- `date_dim_v2`
- `sales_fact_v2`

*(If you prefer a different database name, change `demo123` at the top of `db.sql`.)*

### Phase 2: Run the HYBRIDJOIN ETL Pipeline

```bash
python hybrid.py
```

Enter your MySQL credentials when prompted:

```text
Host (default localhost):
Port (default 3306):
Database name: demo123
DB user: root
DB password: ********
```

Sample runtime output:

```text
[DB] Connected successfully.
[INIT] Product master loaded → 3631 rows, 8 partitions
[INIT] Customer master loaded → 5891 customers
[HYBRIDJOIN] Started.
[HYBRIDJOIN] Loaded 10000 new stream records → w=0
[HYBRIDJOIN] Matched ... rows for key P00069042 → w=...
...
[STREAM] Completed reading transactional CSV.
[HYBRIDJOIN] Completed.
[DONE] All data loaded into DW.
```

### Phase 3: Verify Loaded Data

```sql
USE demo123;

SELECT 'customer_dim_v2' AS tbl, COUNT(*) AS row_count FROM customer_dim_v2
UNION ALL SELECT 'product_dim_v2', COUNT(*) FROM product_dim_v2
UNION ALL SELECT 'store_dim_v2', COUNT(*) FROM store_dim_v2
UNION ALL SELECT 'supplier_dim_v2', COUNT(*) FROM supplier_dim_v2
UNION ALL SELECT 'date_dim_v2', COUNT(*) FROM date_dim_v2
UNION ALL SELECT 'sales_fact_v2', COUNT(*) FROM sales_fact_v2;

SELECT DISTINCT year FROM date_dim_v2 ORDER BY year;
```

---

## 🛡️ Duplicate Handling Strategy

Each dimension table enforces a `UNIQUE` natural key constraint and uses batch deduplication before insertion:

| Table             | Natural Key   | How Duplicates Are Handled |
| ----------------- | ------------- | -------------------------- |
| `customer_dim_v2` | `customer_id` | Deduplicated in-batch with a dict, checked via `SELECT ... WHERE customer_id IN (...)`, and only new records are inserted. |
| `product_dim_v2`  | `product_id`  | Deduplicated in-batch, checked against existing rows, and inserted with `INSERT IGNORE`. |
| `store_dim_v2`    | `store_id`    | Checked against existing rows and inserted with `INSERT IGNORE`. |
| `supplier_dim_v2` | `supplier_id` | Checked against existing rows and inserted with `INSERT IGNORE`. |
| `date_dim_v2`     | `date`        | Deduplicated via `set(date_list)`, checked against existing dates, and inserted with `INSERT IGNORE`. |

Because surrogate keys are resolved prior to loading `sales_fact_v2`, repeated references to the same customer, product, store, supplier, or date consistently map to the same surrogate key.

---

## 📊 OLAP Analytics Queries

All 20 analytical queries are located in `db.sql` (following the DDL statements). You can run individual queries in MySQL Workbench or execute the analytics section after loading data.

| #  | Category              | Query Focus |
| -- | --------------------- | ----------- |
| 1  | Revenue & Trends      | Top 5 products by revenue per month and day type (Weekday vs. Weekend) for 2015 |
| 2  | Customer Analytics    | Total revenue, quantity, and orders grouped by gender, age group, and city category |
| 3  | Product & Customer    | Revenue and quantity by product category and customer occupation |
| 4  | Customer Analytics    | Quarterly sales breakdown by gender and age group (2019) |
| 5  | Product & Customer    | Top 5 customer occupations per product category by revenue |
| 6  | Customer Analytics    | City category and marital status sales across the latest 6 months in the dataset |
| 7  | Customer Analytics    | Average purchase amount by city tenure (`stay_in_current_city_years`) and gender |
| 8  | Geographic Sales      | Top city categories per product category by revenue |
| 9  | Growth Analysis       | Month-over-month (MoM) revenue growth % per product category (2020) |
| 10 | Customer Analytics    | Weekday vs. weekend revenue by age group (2020) |
| 11 | Revenue & Trends      | Top 5 products by revenue per month and day type (Weekday vs. Weekend) for 2020 |
| 12 | Growth Analysis       | Quarter-over-quarter (QoQ) store revenue growth % (2017) |
| 13 | Store & Supplier      | Sales, quantity, transaction count, and average order value by store, supplier, and product |
| 14 | Seasonality           | Seasonal sales breakdown (`Spring`, `Summer`, `Fall`, `Winter`) per product |
| 15 | Store & Supplier      | Monthly revenue volatility % per store-supplier pair |
| 16 | Market Basket         | Product affinity pairs bought together in the same `order_id` |
| 17 | Hierarchical Summary  | Multi-level `WITH ROLLUP` aggregation (Year → Store → Supplier → Category) |
| 18 | Period Comparison     | Half-year (`H1` vs. `H2`) and full-year revenue/quantity per product |
| 19 | Anomaly Detection     | Daily revenue spikes exceeding 2× a product's average daily revenue *(includes filtered and full-status variants)* |
| 20 | Reporting View        | Creates and queries the `STORE_QUARTERLY_SALES` view with quarterly store KPIs |

> **Note on Query 16:** If every `order_id` in the loaded dataset contains only a single product line, the product-pair self-join returns an empty result set.

---

## 🔧 Troubleshooting

| Problem | Cause | Fix |
| ------- | ----- | --- |
| `ModuleNotFoundError: No module named 'mysql'` | Connector package not installed | Run `pip install mysql-connector-python` (use `pip3` on macOS/Linux). |
| `FileNotFoundError` on CSV load | Hardcoded local path in `hybrid.py` doesn't match your machine | Update `CUSTOMER_CSV`, `PRODUCT_CSV`, and `TRANS_CSV` at the top of `hybrid.py`. |
| `Access denied for user` | Incorrect credentials or missing privileges | Recheck MySQL username/password or grant privileges on `demo123.*`. |
| `Unknown database 'demo123'` | Schema script hasn't been executed yet | Run the DDL section of `db.sql` before running `hybrid.py`. |
| `ValueError: time data ... does not match format` | Transaction date isn't formatted as `YYYY-MM-DD` | Ensure dates in `transactional_data.csv` follow `YYYY-MM-DD`. |
| Re-running ETL from scratch | Existing rows remain in tables | Re-run the `DROP TABLE` / `CREATE TABLE` section of `db.sql` before executing `hybrid.py`. |
| Slow execution on large CSVs | Large dataset batch commits / system load | Close heavy apps, adjust `BATCH_SIZE` or `HS`, and verify MySQL is running locally. |

---

## ⚡ Performance Tuning

You can tune the core ETL constants directly in `hybrid.py`:

```python
HS = 10000          # Hash table slot capacity (window size w)
vP = 500            # Product master partition size
BATCH_SIZE = 1000   # Records flushed per MySQL batch insert
```

- **Higher throughput on machines with more RAM:** Increase `HS` (e.g., `20000`) and `BATCH_SIZE` (e.g., `2000`–`5000`).
- **Lower memory footprint:** Reduce `HS` or `vP` (e.g., `vP = 250`).
- **MySQL write tuning:** Increase InnoDB buffer pool size if available:
  ```sql
  SET GLOBAL innodb_buffer_pool_size = 2147483648;  -- 2 GB
  ```
- **Query inspection:** Use `EXPLAIN` on analytical queries to verify index usage on `sales_fact_v2` and dimension tables.

---

## 📄 Documentation

- **`report.docx`** — Detailed project report covering the business problem, star schema design, HYBRIDJOIN architecture, learnings, and conclusions.

---

## 👤 Author & Course Info

- **Author:** Shaban Hassan
- **Course:** DS3003 — Data Warehousing & Business Intelligence
- **License:** Developed for academic coursework under DS3003.
