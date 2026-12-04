# NYC taxi lakehouse on AWS (S3 + Glue PySpark + Apache Iceberg + Athena)

## The problem

NYC's taxi trip files don't keep the same columns from year to year. In the 15 January
files from 2011 to 2025, `passenger_count` and `RatecodeID` change from `int64` to `double`
(2019) and back to `int64` (2024); the location and vendor IDs shrink from `int64` to `int32`
(2024); `airport_fee` becomes `Airport_fee` (2024); fee columns that didn't exist yet are
stored as (almost) empty columns with different types in different years; and
`cbd_congestion_fee` appears for the first time in 2025. A simple "read all files and load
them" Spark job fails on these files (see the result below). This project loads all 15 files into **one** Apache Iceberg
table without losing data, then measures how much partitioning cuts the data (and money)
each Athena query scans. The full column-by-year table is in
[`results/raw_schema_diff.md`](results/raw_schema_diff.md).

## Architecture

```mermaid
flowchart LR
    TLC["NYC TLC website<br/>yellow taxi Parquet<br/>Jan of 2011–2025"] -->|download + footer check| AF
    subgraph laptop["Laptop (Docker)"]
        AF["Airflow 3<br/>DAG: nyc_taxi_lakehouse"]
    end
    AF -->|1. upload raw files| RAW[("S3<br/>raw/yellow/")]
    AF -->|2. start job| GLUE["AWS Glue 5.0<br/>PySpark job<br/>schema evolution"]
    RAW --> GLUE
    GLUE -->|writes| ICE[("S3 warehouse/<br/>Iceberg tables<br/>trips_unpartitioned<br/>trips_partitioned")]
    GLUE -->|table metadata| CAT["Glue Data Catalog"]
    AF -->|3. run benchmark| ATH["Athena (engine v3)"]
    ATH --> ICE
    ATH --> CAT
    TF["Terraform"] -.creates.-> RAW & GLUE & CAT & ATH
```

All AWS resources (S3 bucket, Glue database and job, IAM role, Athena workgroup,
budget alert) are in Terraform under `infra/`.

## How it handles column changes

The Glue job (`glue_jobs/load_trips.py`) reads **one file at a time**, cleans it,
and compares its columns with the table. `glue_jobs/schema_utils.py` decides
what to do with each column, using Iceberg schema evolution:

| What the new file has | What the job does |
|---|---|
| A new column | `ALTER TABLE ... ADD COLUMN` (old rows read `NULL`) |
| A missing column | writes `NULL` for it |
| A smaller number type than the table (int vs bigint) | casts it up, no data lost |
| `double` where the table has `bigint` (`passenger_count`, 2019) | checks every value is a whole number, then converts; stops if any value has a fraction |
| A bigger number type than the table (bigint vs int) | promotes the table column (`ALTER COLUMN ... TYPE bigint`) |
| A column that is empty in every row | ignores its type, so it can't block real values later |
| A different letter case (`Airport_fee`) | names are lower-cased, so it lands in `airport_fee` |
| Times stored in nanoseconds | converted to microsecond timestamps |
| Anything unsafe (text vs number) | stops with a clear error. It never guesses. |

Every change is written to a load report, and row counts are checked against
each raw file's Parquet footer. Re-running the job skips files already loaded.

The same rows go into two Iceberg tables so they can be compared:

* `trips_unpartitioned` – no partitions
* `trips_partitioned` – hidden partitioning by `months(tpep_pickup_datetime)`

## Result

Measured in one run on 2026-12-04. All numbers come from the files in [`results/`](results/).

### 1. All 15 years load into one table, with nothing lost

- **124,642,029 rows** loaded. That is exactly the sum of the row counts in the 15 raw files'
  Parquet footers, and every file matches ([`results/LOAD.md`](results/LOAD.md)).
- **The naive way fails.** Reading all files in one Spark call stopped both ways we tried
  (errors from the Glue job log):
  - with `mergeSchema`: `Failed to merge incompatible data types "BIGINT" and "DOUBLE"`
  - without it: `Parquet column cannot be converted … column: [airport_fee], physicalType: INT32, logicalType: double`
- **30 schema actions** made the files fit, for example: `passenger_count` and `ratecodeid`
  arrive as `double` in 2019–2023 and were checked to be whole numbers before converting to
  `bigint` (5 files); the IDs arrive as `int` in 2024–2025 and were cast up; `cbd_congestion_fee`
  was added in 2025 and reads `NULL` for all older rows.
- The Glue job ran **17.4 minutes** on 2 G.1X workers (0.58 DPU-hours, about **$0.26** at
  $0.44 per DPU-hour).

### 2. Partitioning cuts the data Athena scans, when the query filters on time

Same 124.6 million rows in both tables; each query ran 3 times per table and both tables returned
the same answer ([`results/RESULTS.md`](results/RESULTS.md)).

| query | not partitioned | partitioned by month | less data scanned | cost per query |
|---|---:|---:|---:|---:|
| q1: one month (Jan 2019) | 87.2 MB | 7.7 MB | **91.1%** | $0.000420 → $0.000048 |
| q2: Jan 2023 – Jan 2025 | 73.3 MB | 48.7 MB | **33.6%** | $0.000353 → $0.000234 |
| q3: Jan 2025 trips with the new fee | 37.0 MB | 0.4 MB | **98.9%** | $0.000176 → $0.000048 |
| q4: no time filter (control) | 102.6 MB | 102.7 MB | 0% | $0.000491 → $0.000491 |

What this shows:
- Partitioning helps only when the query filters on the partition column. q4 has no time
  filter, so it scans the same data either way.
- The cost drops less than the data scanned (q1: 88.6% vs 91.1%) because Athena bills at least
  10 MB per query.
- Even without partitions, Athena scans only a small part of the 1,591 MB table, because Parquet
  lets it read only the needed columns. Partitioning adds skipping by month on top of that.
- The trade-off: the partitioned table has 71 data files instead of 20.

**Found along the way:** the January 2019 file has 7,696,617 rows, but only 7,696,080 have a
pickup time in January 2019, so 537 rows carry dates outside the file's month. The fee columns
also have a few stray values in years before those fees existed (for example 12 rows in 2018).

## How to run it

You need: an AWS account, the AWS CLI with a profile called `nyc-taxi`,
Terraform ≥ 1.6, Docker, Python 3.11+. Full step-by-step notes (including
the AWS login setup) are in [RUNBOOK.md](RUNBOOK.md).

```bash
make test          # unit tests, no AWS needed
make billing       # 1. budget alert first (emails you at $1 and $5)
make infra         # 2. S3, Glue, Athena, IAM
make env           # 3. write .env for Airflow from Terraform outputs
make airflow-up    # 4. Airflow at http://localhost:8080
make run           # 5. trigger the DAG: upload -> Glue load -> report -> Athena benchmark
make destroy       # 6. delete everything in AWS
```

Results are written to `results/`.

**Cost guards:** budget alert, Glue job timeout of 45 minutes with 2 workers and
no retries, an Athena per-query scan limit of 10 GB, and lifecycle rules that
delete Athena results after 7 days.

## What I'd do next

- Load every month, not just January, and add green taxi and for-hire-vehicle trips.
- Run Iceberg maintenance (`rewrite_data_files`, `expire_snapshots`) and measure the effect of compaction.
- Add data-quality checks with a quarantine table, starting with the 537 January 2019 rows whose pickup date falls outside the file's month.
- Run the DAG on Amazon MWAA or trigger it when TLC publishes a new month.

## Data

[NYC Taxi & Limousine Commission trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
The TLC says it did not create the trip data and makes no claims about its accuracy.
