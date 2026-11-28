# Smart Factory ETL Pipeline

A Python ETL pipeline that combines IoT sensor telemetry and quality-control (QC) inspection logs from a factory floor into a SQLite database ready for analysis.

## Project structure

```
.
├── README.md
├── ETL_Engineering_Report.pdf      # Written report on design decisions
├── ETL_Pipeline_Walkthrough.mp4    # Video walkthrough of the pipeline
└── src/
    ├── etl_pipeline.py             # The pipeline (extract → transform → load)
    ├── iot_telemetry_data.csv      # Raw sensor telemetry (10,000 rows, UTF-8)
    ├── qc_inspection_logs.csv      # Raw QC inspection logs (2,500 rows, ISO-8859-1)
    ├── sample_queries.sql          # Queries for checking and exploring the output
    └── smart_factory.db            # Output database (regenerated on every run)
```

## Requirements

- Python 3.9+
- pandas

```bash
pip install pandas
```

## Running the pipeline

```bash
cd src
python etl_pipeline.py
```

The script reads both CSVs from `src/`, rebuilds `src/smart_factory.db` from scratch, and logs each stage along with row counts for every table.

## How it works

### 1. Extract

| Source | Encoding | Filtering |
|---|---|---|
| `iot_telemetry_data.csv` | UTF-8 | Keeps the last 7 days relative to the latest timestamp in the file |
| `qc_inspection_logs.csv` | ISO-8859-1 | Keeps only inspections with status `Completed` |

Rows with timestamps that can't be parsed are dropped. Column names are normalized to `snake_case`, and the QC columns are renamed to match the telemetry schema (`LINE_CODE` → `line_id`, `EQUIPMENT_TAG` → `machine_id`, and so on).

### 2. Transform

**Sensor cleaning**
- The error codes `-999.0` and `-1.0`, along with missing values, are treated as null.
- Readings outside their operating bounds are treated as null:

  | Sensor | Valid range |
  |---|---|
  | Temperature (°C) | 0 – 150 |
  | Pressure (bar) | 0 – 10 |
  | Vibration (mm/s) | 0 – 100 |

- Null values are forward-filled.
- Every row gets a `data_quality` tag: `good` if all of its readings were valid, `estimated` if any of them was filled.

**Schema standardization:** sensor columns are renamed (`temp_c` → `temperature`, etc.), and each reading gets a 16-character SHA-256 `record_id`.

**Join:** sensor readings are left-joined to QC checks on `(timestamp, line_id, machine_id)`, with timestamps truncated to the second. Readings with no matching check get `quality_status = NOT_CHECKED`.

**Hourly aggregation:** readings are grouped by `(hour, line_id, machine_id)` to compute average, min and max temperature, average pressure and vibration, total checks, defect count, and defect rate (%).

### 3. Load

The pipeline writes three tables to `smart_factory.db`:

| Table | Description | Rows (current data) |
|---|---|---|
| `sensor_readings` | Cleaned sensor readings with `data_quality` tag | 6,971 |
| `quality_checks` | Completed QC inspections | 1,463 |
| `hourly_summary` | Hourly metrics per line and machine | 3,801 |

With the current data, the sensor window covers **2026-03-04 → 2026-03-11**. Of the sensor readings, 6,287 are tagged `good` and 684 `estimated`.

## Database schema

```sql
sensor_readings (record_id TEXT PK, timestamp TEXT, line_id TEXT, machine_id TEXT,
                 temperature REAL, pressure REAL, vibration REAL, power REAL,
                 data_quality TEXT)

quality_checks  (check_id INTEGER PK AUTOINCREMENT, timestamp TEXT, line_id TEXT,
                 machine_id TEXT, qc_result TEXT, defect_type TEXT)

hourly_summary  (summary_id INTEGER PK AUTOINCREMENT, hour TEXT, line_id TEXT,
                 machine_id TEXT, avg_temperature REAL, min_temperature REAL,
                 max_temperature REAL, avg_pressure REAL, avg_vibration REAL,
                 total_checks INTEGER, defect_count INTEGER, defect_rate REAL)
```

Timestamps are stored as `YYYY-MM-DD HH:MM:SS`.

## Exploring the output

`src/sample_queries.sql` contains nine queries that check the load and explore the results:

1. Row counts per table
2. Time window covered by the sensor data
3. `good` vs `estimated` readings
4. Bounds check (every count should be 0)
5. QC outcome breakdown
6. Most common defect types
7. Machines with the highest defect rate
8. Average sensor conditions per line
9. Sensor readings at the moment a QC check failed

Run them in [DB Browser for SQLite](https://sqlitebrowser.org/) or from the command line:

```bash
sqlite3 src/smart_factory.db < src/sample_queries.sql
```

## Further reading

- **`ETL_Engineering_Report.pdf`** covers the design decisions and trade-offs in detail.
- **`ETL_Pipeline_Walkthrough.mp4`** is a video demo of the pipeline running end to end.
