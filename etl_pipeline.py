"""
Smart Factory ETL Pipeline
---------------------------
Extracts, transforms, and loads IoT telemetry and QC inspection data
into a SQLite database (smart_factory.db).
"""

import hashlib
import logging
import sqlite3
from pathlib import Path

import pandas as pd

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
TELEMETRY_CSV = BASE_DIR / "iot_telemetry_data.csv"
QC_CSV = BASE_DIR / "qc_inspection_logs.csv"
DB_PATH = BASE_DIR / "smart_factory.db"

TELEMETRY_COLS = ["Timestamp", "Line ID", "Machine ID", "Temp_C", "Pressure_bar", "Vibration_mms", "Power_kW"]
QC_COLS = ["INSPECTION_TIME", "LINE_CODE", "EQUIPMENT_TAG", "INSPECTION_STATUS", "QC_RESULT", "DEFECT_TYPE"]

# Operating bounds for sensor validation
BOUNDS = {
    "temperature": (0, 150),
    "pressure": (0, 10),
    "vibration": (0, 100),
}

# Error codes that represent missing / invalid sensor readings
ERROR_CODES = [-999.0, -1.0]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Phase 1: EXTRACT
# ---------------------------------------------------------------------------
def extract_telemetry(csv_path: Path) -> pd.DataFrame:
    """Read telemetry CSV and filter to the last 7 days relative to max timestamp."""
    logger.info("Extracting telemetry data from %s", csv_path)
    try:
        df = pd.read_csv(csv_path, encoding="utf-8", usecols=TELEMETRY_COLS)
    except FileNotFoundError:
        logger.error("Telemetry CSV not found: %s", csv_path)
        raise
    except Exception as exc:  # noqa: BLE001
        logger.error("Failed to read telemetry CSV: %s", exc)
        raise

    # Normalize column names early so downstream logic is consistent
    df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]

    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    df = df.dropna(subset=["timestamp"])

    max_ts = df["timestamp"].max()
    cutoff = max_ts - pd.Timedelta(days=7)
    df = df[df["timestamp"] >= cutoff].copy()

    logger.info("Telemetry extracted: %d rows (max ts: %s, cutoff: %s)", len(df), max_ts, cutoff)
    return df


def extract_qc(csv_path: Path) -> pd.DataFrame:
    """Read QC inspection CSV (ISO-8859-1) and keep only 'Completed' inspections."""
    logger.info("Extracting QC data from %s", csv_path)
    try:
        df = pd.read_csv(csv_path, encoding="iso-8859-1", usecols=QC_COLS)
    except FileNotFoundError:
        logger.error("QC CSV not found: %s", csv_path)
        raise
    except Exception as exc:  # noqa: BLE001
        logger.error("Failed to read QC CSV: %s", exc)
        raise

    # Normalize column names to match telemetry schema
    col_map = {
        "inspection_time": "timestamp",
        "line_code": "line_id",
        "equipment_tag": "machine_id",
        "inspection_status": "inspection_status",
        "qc_result": "qc_result",
        "defect_type": "defect_type",
    }
    df.columns = [c.strip().lower() for c in df.columns]
    df = df.rename(columns=col_map)

    df = df[df["inspection_status"] == "Completed"].copy()
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    df = df.dropna(subset=["timestamp"])

    logger.info("QC extracted: %d completed inspections", len(df))
    return df


# ---------------------------------------------------------------------------
# Phase 2: TRANSFORM
# ---------------------------------------------------------------------------
def clean_sensor_data(df: pd.DataFrame) -> pd.DataFrame:
    """Replace error codes/nulls with NaN, validate bounds, forward-fill, tag quality."""
    logger.info("Cleaning sensor data: %d rows", len(df))

    # Work on numeric sensor columns
    sensor_cols = ["temp_c", "pressure_bar", "vibration_mms", "power_kw"]

    # 1. Replace error codes and existing nulls with NaN
    for col in sensor_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce")
        df.loc[df[col].isin(ERROR_CODES), col] = pd.NA
        df.loc[df[col].isna(), col] = pd.NA

    # 2. Validate operating bounds for temp, pressure, vibration
    bounds_map = {
        "temp_c": BOUNDS["temperature"],
        "pressure_bar": BOUNDS["pressure"],
        "vibration_mms": BOUNDS["vibration"],
    }
    for col, (low, high) in bounds_map.items():
        out_of_range = (df[col] < low) | (df[col] > high)
        df.loc[out_of_range, col] = pd.NA

    # Track which cells are valid before forward-filling: error codes, nulls and
    # out-of-range readings are all NaN at this point, so they count as filled below.
    original_valid = df[sensor_cols].notna()

    # 3. Forward-fill NaN values
    df[sensor_cols] = df[sensor_cols].ffill()

    # 4. Determine data_quality: "estimated" if any sensor value was forward-filled,
    #    "good" if all sensor values were originally valid and in-range
    needed_fill = ~original_valid & df[sensor_cols].notna()
    df["data_quality"] = "good"
    df.loc[needed_fill.any(axis=1), "data_quality"] = "estimated"

    logger.info(
        "Sensor cleaning complete: %d good, %d estimated",
        (df["data_quality"] == "good").sum(),
        (df["data_quality"] == "estimated").sum(),
    )
    return df


def standardize_schemas(telemetry_df: pd.DataFrame, qc_df: pd.DataFrame):
    """Standardize column names and create record_id for telemetry."""
    logger.info("Standardizing schemas")

    # Telemetry: rename columns to match schema
    tel = telemetry_df.copy()
    tel = tel.rename(columns={
        "temp_c": "temperature",
        "pressure_bar": "pressure",
        "vibration_mms": "vibration",
        "power_kw": "power",
    })

    # Create unique record_id per sensor row (include row position to avoid hash collisions
    # when multiple readings share the same timestamp/line/machine).
    tel = tel.reset_index(drop=True)

    def make_record_id(row):
        key = f"{row['timestamp'].isoformat()}|{row['line_id']}|{row['machine_id']}|{row.name}"
        return hashlib.sha256(key.encode()).hexdigest()[:16]

    tel["record_id"] = tel.apply(make_record_id, axis=1)

    # QC: already renamed in extract, just ensure column order
    qc = qc_df.copy()
    qc = qc[["timestamp", "line_id", "machine_id", "qc_result", "defect_type"]]

    return tel, qc


def join_datasets(sensor_df: pd.DataFrame, qc_df: pd.DataFrame) -> pd.DataFrame:
    """Left join sensor data with QC data on (timestamp, line_id, machine_id)."""
    logger.info("Joining sensor and QC datasets")

    # Ensure timestamps are normalized to the same precision for matching
    sensor_df = sensor_df.copy()
    qc_df = qc_df.copy()

    # Truncate timestamps to seconds for matching
    sensor_df["_ts_match"] = sensor_df["timestamp"].dt.floor("s")
    qc_df["_ts_match"] = qc_df["timestamp"].dt.floor("s")

    merged = sensor_df.merge(
        qc_df[["_ts_match", "line_id", "machine_id", "qc_result", "defect_type"]],
        on=["_ts_match", "line_id", "machine_id"],
        how="left",
        suffixes=("", "_qc"),
    )

    # Create quality_status column
    merged["quality_status"] = "NOT_CHECKED"
    merged.loc[merged["qc_result"].notna(), "quality_status"] = merged.loc[
        merged["qc_result"].notna(), "qc_result"
    ]

    # Drop helper column and duplicate qc_result/defect_type from right side
    merged = merged.drop(columns=["_ts_match"])

    logger.info("Join complete: %d rows, %d with QC match", len(merged), merged["qc_result"].notna().sum())
    return merged


def aggregate_hourly(merged_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate joined data by (hour, line_id, machine_id)."""
    logger.info("Aggregating hourly metrics")

    df = merged_df.copy()
    df["hour"] = df["timestamp"].dt.floor("h")

    agg = (
        df.groupby(["hour", "line_id", "machine_id"])
        .agg(
            avg_temperature=("temperature", "mean"),
            min_temperature=("temperature", "min"),
            max_temperature=("temperature", "max"),
            avg_pressure=("pressure", "mean"),
            avg_vibration=("vibration", "mean"),
            total_checks=("qc_result", "count"),
            defect_count=("qc_result", lambda x: (x == "FAIL").sum()),
        )
        .reset_index()
    )

    # Compute defect_rate
    agg["defect_rate"] = (agg["defect_count"] / agg["total_checks"] * 100).round(2)
    agg["defect_rate"] = agg["defect_rate"].fillna(0)

    # Round numeric columns
    for col in ["avg_temperature", "min_temperature", "max_temperature", "avg_pressure", "avg_vibration"]:
        agg[col] = agg[col].round(2)

    logger.info("Hourly aggregation complete: %d summary rows", len(agg))
    return agg


# ---------------------------------------------------------------------------
# Phase 3: LOAD
# ---------------------------------------------------------------------------
def load_to_database(sensor_df: pd.DataFrame, qc_df: pd.DataFrame, hourly_df: pd.DataFrame, db_path: Path):
    """Create SQLite database and populate the three tables."""
    logger.info("Loading data into SQLite database: %s", db_path)

    if db_path.exists():
        db_path.unlink()

    conn = sqlite3.connect(str(db_path))
    try:
        cursor = conn.cursor()

        # 1. sensor_readings
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS sensor_readings (
                record_id TEXT PRIMARY KEY,
                timestamp TEXT,
                line_id TEXT,
                machine_id TEXT,
                temperature REAL,
                pressure REAL,
                vibration REAL,
                power REAL,
                data_quality TEXT
            )
        """)

        sensor_to_load = sensor_df[[
            "record_id", "timestamp", "line_id", "machine_id",
            "temperature", "pressure", "vibration", "power", "data_quality",
        ]].copy()
        sensor_to_load["timestamp"] = sensor_to_load["timestamp"].dt.strftime("%Y-%m-%d %H:%M:%S")
        sensor_to_load.to_sql("sensor_readings", conn, if_exists="append", index=False)

        # 2. quality_checks
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS quality_checks (
                check_id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT,
                line_id TEXT,
                machine_id TEXT,
                qc_result TEXT,
                defect_type TEXT
            )
        """)

        qc_to_load = qc_df[[
            "timestamp", "line_id", "machine_id", "qc_result", "defect_type",
        ]].copy()
        qc_to_load["timestamp"] = qc_to_load["timestamp"].dt.strftime("%Y-%m-%d %H:%M:%S")
        qc_to_load.to_sql("quality_checks", conn, if_exists="append", index=False)

        # 3. hourly_summary
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS hourly_summary (
                summary_id INTEGER PRIMARY KEY AUTOINCREMENT,
                hour TEXT,
                line_id TEXT,
                machine_id TEXT,
                avg_temperature REAL,
                min_temperature REAL,
                max_temperature REAL,
                avg_pressure REAL,
                avg_vibration REAL,
                total_checks INTEGER,
                defect_count INTEGER,
                defect_rate REAL
            )
        """)

        hourly_to_load = hourly_df.copy()
        hourly_to_load["hour"] = hourly_to_load["hour"].dt.strftime("%Y-%m-%d %H:%M:%S")
        hourly_to_load.to_sql("hourly_summary", conn, if_exists="append", index=False)

        conn.commit()
        logger.info("Database loaded successfully")

        # Verification queries
        for table in ["sensor_readings", "quality_checks", "hourly_summary"]:
            count = cursor.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            logger.info("Table %s: %d rows", table, count)

    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Main ETL Orchestration
# ---------------------------------------------------------------------------
def run_etl():
    """Execute the full ETL pipeline end-to-end."""
    logger.info("=" * 60)
    logger.info("Starting Smart Factory ETL Pipeline")
    logger.info("=" * 60)

    # Phase 1: Extract
    telemetry_raw = extract_telemetry(TELEMETRY_CSV)
    qc_raw = extract_qc(QC_CSV)

    # Phase 2: Transform
    telemetry_clean = clean_sensor_data(telemetry_raw)
    sensor_std, qc_std = standardize_schemas(telemetry_clean, qc_raw)
    joined = join_datasets(sensor_std, qc_std)
    hourly = aggregate_hourly(joined)

    # Phase 3: Load
    load_to_database(sensor_std, qc_std, hourly, DB_PATH)

    logger.info("=" * 60)
    logger.info("ETL Pipeline completed successfully")
    logger.info("Database: %s", DB_PATH)
    logger.info("=" * 60)


if __name__ == "__main__":
    run_etl()