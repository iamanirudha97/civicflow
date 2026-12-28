# Sample output — 2024-01-03

Generated from the S3 partitions for `created_date=2024-01-03` (9,534 requests). Every table is partitioned by `created_date` (a `DATE`, New York day), which is the folder name, not a column inside the files.

## `curated` — 9,534 rows

| Column | Type |
|---|---|
| `unique_key` | `string` |
| `created_timestamp` | `timestamp[ns]` |
| `closed_date` | `timestamp[ns]` |
| `agency` | `string` |
| `complaint_type` | `string` |
| `descriptor` | `string` |
| `borough` | `string` |
| `status` | `string` |
| `resolution_description` | `string` |
| `open_data_channel_type` | `string` |
| `latitude` | `double` |
| `longitude` | `double` |
| `invalid_closed_date` | `bool` |
| `invalid_latitude` | `bool` |
| `invalid_longitude` | `bool` |
| `negative_resolution_time` | `bool` |
| `closed_without_closed_date` | `bool` |
| `resolution_hours` | `double` |

Sample rows:

| unique_key | created_timestamp | closed_date | agency | complaint_type | borough | status | resolution_hours |
|---|---|---|---|---|---|---|---|
| 59920843 | 2024-01-03 05:06:00 | 2024-01-03 19:18:22 | HPD | HEAT/HOT WATER | BRONX | CLOSED | 14.21 |
| 59920828 | 2024-01-03 13:05:00 | 2024-01-06 01:21:21 | HPD | HEAT/HOT WATER | MANHATTAN | CLOSED | 60.27 |
| 59919119 | 2024-01-03 15:58:33 | 2024-01-03 16:47:27 | NYPD | ILLEGAL PARKING | BROOKLYN | CLOSED | 0.81 |

## `gold/complaints_by_type` — 127 rows

| Column | Type |
|---|---|
| `complaint_type` | `string` |
| `request_count` | `int64` |

Sample rows:

| complaint_type | request_count |
|---|---|
| ILLEGAL PARKING | 1468 |
| HEAT/HOT WATER | 1327 |
| NOISE - RESIDENTIAL | 657 |

## `gold/complaints_by_agency` — 14 rows

| Column | Type |
|---|---|
| `agency` | `string` |
| `request_count` | `int64` |

Sample rows:

| agency | request_count |
|---|---|
| NYPD | 3450 |
| HPD | 3036 |
| DSNY | 831 |

## `gold/complaints_by_borough` — 6 rows

| Column | Type |
|---|---|
| `borough` | `string` |
| `request_count` | `int64` |

Sample rows:

| borough | request_count |
|---|---|
| BROOKLYN | 3151 |
| QUEENS | 2094 |
| BRONX | 2030 |

## `gold/resolution_by_type` — 124 rows

| Column | Type |
|---|---|
| `complaint_type` | `string` |
| `avg_resolution_hours` | `double` |
| `median_resolution_hours` | `double` |
| `p90_resolution_hours` | `double` |

Sample rows:

| complaint_type | avg_resolution_hours | median_resolution_hours | p90_resolution_hours |
|---|---|---|---|
| FOOD ESTABLISHMENT | 3654.44 | 3655.49 | 3661.50 |
| BRIDGE CONDITION | 2507.39 | 2369.05 | 5910.80 |
| DUMPSTER COMPLAINT | 92.30 | 42.64 | 213.21 |

## `gold/resolution_by_agency` — 14 rows

| Column | Type |
|---|---|
| `agency` | `string` |
| `avg_resolution_hours` | `double` |
| `median_resolution_hours` | `double` |
| `p90_resolution_hours` | `double` |

Sample rows:

| agency | avg_resolution_hours | median_resolution_hours | p90_resolution_hours |
|---|---|---|---|
| DOB | 1145.04 | 357.83 | 2473.00 |
| DOHMH | 1543.64 | 15.09 | 3665.02 |
| TLC | 1969.95 | 1967.23 | 3669.18 |

## `gold/status_mix` — 6 rows

| Column | Type |
|---|---|
| `borough` | `string` |
| `total_requests` | `int64` |
| `closed_requests` | `int64` |
| `open_requests` | `int64` |
| `unknown_requests` | `int64` |

Sample rows:

| borough | total_requests | closed_requests | open_requests | unknown_requests |
|---|---|---|---|---|
| UNSPECIFIED | 9 | 8 | 1 | 0 |
| STATEN ISLAND | 355 | 350 | 5 | 0 |
| BROOKLYN | 3151 | 3132 | 18 | 1 |

## `gold/top_complaints_by_borough` — 30 rows

| Column | Type |
|---|---|
| `borough` | `string` |
| `complaint_type` | `string` |
| `request_count` | `int64` |
| `rank` | `int32` |

Sample rows:

| borough | complaint_type | request_count | rank |
|---|---|---|---|
| BROOKLYN | ILLEGAL PARKING | 636 | 1 |
| BRONX | HEAT/HOT WATER | 508 | 1 |
| QUEENS | ILLEGAL PARKING | 423 | 1 |

## `gold/daily_volume_trend` — 1 rows

| Column | Type |
|---|---|
| `request_count` | `int64` |
| `rolling_avg_7d` | `double` |
| `days_in_window` | `int64` |

Sample rows:

| request_count | rolling_avg_7d | days_in_window |
|---|---|---|
| 9534 | 8774.33 | 3 |

`created_timestamp` and `closed_date` are stored as Spark INT96 timestamps in UTC; 05:00 UTC is midnight in New York in winter.
