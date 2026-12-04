# Load report

## The naive way: one Spark read over all files

- `merge_schema`: **failed** (34.0s): `An error occurred while calling o246.parquet.`
- `default_read`: **failed** (16.3s): `An error occurred while calling o322.collectToPython.`

## Schema changes made while loading

| file | action | column | from | to |
|---|---|---|---|---|
| yellow_tripdata_2011-01.parquet | create_table | * |  |  |
| yellow_tripdata_2012-01.parquet | cast_incoming | congestion_surcharge | void | double |
| yellow_tripdata_2012-01.parquet | cast_incoming | airport_fee | void | double |
| yellow_tripdata_2013-01.parquet | cast_incoming | congestion_surcharge | void | double |
| yellow_tripdata_2013-01.parquet | cast_incoming | airport_fee | void | double |
| yellow_tripdata_2014-01.parquet | cast_incoming | airport_fee | void | double |
| yellow_tripdata_2015-01.parquet | cast_incoming | congestion_surcharge | void | double |
| yellow_tripdata_2015-01.parquet | cast_incoming | airport_fee | void | double |
| yellow_tripdata_2016-01.parquet | cast_incoming | congestion_surcharge | void | double |
| yellow_tripdata_2016-01.parquet | cast_incoming | airport_fee | void | double |
| yellow_tripdata_2017-01.parquet | cast_incoming | congestion_surcharge | void | double |
| yellow_tripdata_2017-01.parquet | cast_incoming | airport_fee | void | double |
| yellow_tripdata_2019-01.parquet | cast_if_whole_numbers | passenger_count | double | bigint |
| yellow_tripdata_2019-01.parquet | cast_if_whole_numbers | ratecodeid | double | bigint |
| yellow_tripdata_2019-01.parquet | cast_incoming | airport_fee | void | double |
| yellow_tripdata_2020-01.parquet | cast_if_whole_numbers | passenger_count | double | bigint |
| yellow_tripdata_2020-01.parquet | cast_if_whole_numbers | ratecodeid | double | bigint |
| yellow_tripdata_2020-01.parquet | cast_incoming | airport_fee | void | double |
| yellow_tripdata_2021-01.parquet | cast_if_whole_numbers | passenger_count | double | bigint |
| yellow_tripdata_2021-01.parquet | cast_if_whole_numbers | ratecodeid | double | bigint |
| yellow_tripdata_2022-01.parquet | cast_if_whole_numbers | passenger_count | double | bigint |
| yellow_tripdata_2022-01.parquet | cast_if_whole_numbers | ratecodeid | double | bigint |
| yellow_tripdata_2023-01.parquet | cast_if_whole_numbers | passenger_count | double | bigint |
| yellow_tripdata_2023-01.parquet | cast_if_whole_numbers | ratecodeid | double | bigint |
| yellow_tripdata_2024-01.parquet | cast_incoming | vendorid | int | bigint |
| yellow_tripdata_2024-01.parquet | cast_incoming | pulocationid | int | bigint |
| yellow_tripdata_2024-01.parquet | cast_incoming | dolocationid | int | bigint |
| yellow_tripdata_2025-01.parquet | cast_incoming | vendorid | int | bigint |
| yellow_tripdata_2025-01.parquet | cast_incoming | pulocationid | int | bigint |
| yellow_tripdata_2025-01.parquet | cast_incoming | dolocationid | int | bigint |
| yellow_tripdata_2025-01.parquet | add_column | cbd_congestion_fee |  | double |

## Row counts: raw file footer vs. Iceberg table

| file | rows in raw file | rows in table | match |
|---|---:|---:|:---:|
| yellow_tripdata_2011-01.parquet | 13,464,997 | 13,464,997 | yes |
| yellow_tripdata_2012-01.parquet | 13,058,348 | 13,058,348 | yes |
| yellow_tripdata_2013-01.parquet | 14,776,617 | 14,776,617 | yes |
| yellow_tripdata_2014-01.parquet | 13,782,517 | 13,782,517 | yes |
| yellow_tripdata_2015-01.parquet | 12,741,035 | 12,741,035 | yes |
| yellow_tripdata_2016-01.parquet | 10,905,067 | 10,905,067 | yes |
| yellow_tripdata_2017-01.parquet | 9,710,820 | 9,710,820 | yes |
| yellow_tripdata_2018-01.parquet | 8,760,687 | 8,760,687 | yes |
| yellow_tripdata_2019-01.parquet | 7,696,617 | 7,696,617 | yes |
| yellow_tripdata_2020-01.parquet | 6,405,008 | 6,405,008 | yes |
| yellow_tripdata_2021-01.parquet | 1,369,769 | 1,369,769 | yes |
| yellow_tripdata_2022-01.parquet | 2,463,931 | 2,463,931 | yes |
| yellow_tripdata_2023-01.parquet | 3,066,766 | 3,066,766 | yes |
| yellow_tripdata_2024-01.parquet | 2,964,624 | 2,964,624 | yes |
| yellow_tripdata_2025-01.parquet | 3,475,226 | 3,475,226 | yes |
| **total** | **124,642,029** | **124,642,029** | yes |

Table totals: {'unpartitioned': 124642029, 'partitioned': 124642029}
