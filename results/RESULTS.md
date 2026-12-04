# Benchmark results

Run at 2026-12-04 17:13 UTC, Athena workgroup `nyc-taxi`, 3 runs per query (data scanned is the same every run).

## Data scanned and cost per query

| query | not partitioned | partitioned | less data scanned | cost not partitioned | cost partitioned | same answer |
|---|---:|---:|---:|---:|---:|:---:|
| q1_one_month: Trips and average fare in one month (Jan 2019) | 87.2 MB | 7.7 MB | 91.1% | $0.000420 | $0.000048 | yes |
| q2_three_years: Revenue per month, Jan 2023 to Jan 2025 | 73.3 MB | 48.7 MB | 33.6% | $0.000353 | $0.000234 | yes |
| q3_new_column_2025: How many Jan 2025 trips paid the new congestion-zone fee | 37.0 MB | 0.4 MB | 98.9% | $0.000176 | $0.000048 | yes |
| q4_no_time_filter: Top pickup zones over all years (no time filter: partitioning can't help) | 102.6 MB | 102.7 MB | -0.0% | $0.000491 | $0.000491 | yes |

## Tables

| table | rows | data files | size |
|---|---:|---:|---:|
| trips_unpartitioned | 124,642,029 | 20 | 1,591.5 MB |
| trips_partitioned | 124,642,029 | 71 | 1,590.5 MB |

## New columns by file (schema evolution)

| source_file | rows | has_congestion_surcharge | has_airport_fee | has_cbd_congestion_fee |
|---|---:|---:|---:|---:|
| yellow_tripdata_2011-01.parquet | 13,464,997 | 1 | 1 | 0 |
| yellow_tripdata_2012-01.parquet | 13,058,348 | 0 | 0 | 0 |
| yellow_tripdata_2013-01.parquet | 14,776,617 | 0 | 0 | 0 |
| yellow_tripdata_2014-01.parquet | 13,782,517 | 2 | 0 | 0 |
| yellow_tripdata_2015-01.parquet | 12,741,035 | 0 | 0 | 0 |
| yellow_tripdata_2016-01.parquet | 10,905,067 | 0 | 0 | 0 |
| yellow_tripdata_2017-01.parquet | 9,710,820 | 0 | 0 | 0 |
| yellow_tripdata_2018-01.parquet | 8,760,687 | 12 | 12 | 0 |
| yellow_tripdata_2019-01.parquet | 7,696,617 | 2,811,730 | 0 | 0 |
| yellow_tripdata_2020-01.parquet | 6,405,008 | 6,339,567 | 0 | 0 |
| yellow_tripdata_2021-01.parquet | 1,369,769 | 1,271,417 | 5 | 0 |
| yellow_tripdata_2022-01.parquet | 2,463,931 | 2,392,428 | 2,392,428 | 0 |
| yellow_tripdata_2023-01.parquet | 3,066,766 | 2,995,023 | 2,995,023 | 0 |
| yellow_tripdata_2024-01.parquet | 2,964,624 | 2,824,462 | 2,824,462 | 0 |
| yellow_tripdata_2025-01.parquet | 3,475,226 | 2,935,077 | 2,935,077 | 3,475,226 |
