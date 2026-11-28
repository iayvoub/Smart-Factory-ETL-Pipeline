-- Sample queries for smart_factory.db
-- Run one at a time in DB Browser's "Execute SQL" tab (select a query, then Cmd+Return).

-- 1. Row count per table (shows all 3 tables are populated)
SELECT 'sensor_readings' AS table_name, COUNT(*) AS row_count FROM sensor_readings
UNION ALL SELECT 'quality_checks', COUNT(*) FROM quality_checks
UNION ALL SELECT 'hourly_summary', COUNT(*) FROM hourly_summary;

-- 2. Time window check: sensor data covers the last 7 days of the file
SELECT MIN(timestamp) AS first_reading, MAX(timestamp) AS last_reading
FROM sensor_readings;

-- 3. Data cleaning result: rows kept as-is vs. forward-filled
SELECT data_quality, COUNT(*) AS readings
FROM sensor_readings
GROUP BY data_quality;

-- 4. Cleaning worked: every value is inside the operating bounds (should all be 0)
SELECT
  SUM(temperature < 0 OR temperature > 150) AS bad_temperature,
  SUM(pressure    < 0 OR pressure    > 10)  AS bad_pressure,
  SUM(vibration   < 0 OR vibration   > 100) AS bad_vibration
FROM sensor_readings;

-- 5. QC outcome breakdown (only 'Completed' inspections were loaded)
SELECT qc_result, COUNT(*) AS inspections
FROM quality_checks
GROUP BY qc_result;

-- 6. Most common defect types
SELECT defect_type, COUNT(*) AS occurrences
FROM quality_checks
WHERE qc_result = 'FAIL'
GROUP BY defect_type
ORDER BY occurrences DESC;

-- 7. Machines with the highest defect rate (from the hourly summary)
SELECT line_id, machine_id,
       SUM(total_checks)  AS checks,
       SUM(defect_count)  AS defects,
       ROUND(100.0 * SUM(defect_count) / SUM(total_checks), 2) AS defect_rate_pct
FROM hourly_summary
GROUP BY line_id, machine_id
HAVING SUM(total_checks) > 0
ORDER BY defect_rate_pct DESC
LIMIT 10;

-- 8. Average sensor conditions per production line
SELECT line_id,
       ROUND(AVG(avg_temperature), 2) AS avg_temp_c,
       ROUND(AVG(avg_pressure), 2)    AS avg_pressure_bar,
       ROUND(AVG(avg_vibration), 2)   AS avg_vibration_mms
FROM hourly_summary
GROUP BY line_id
ORDER BY line_id;

-- 9. Join example: sensor readings at the moment a QC check failed
SELECT s.timestamp, s.line_id, s.machine_id,
       s.temperature, s.pressure, s.vibration,
       q.qc_result, q.defect_type
FROM sensor_readings s
JOIN quality_checks q
  ON s.timestamp = q.timestamp
 AND s.line_id   = q.line_id
 AND s.machine_id = q.machine_id
WHERE q.qc_result = 'FAIL'
LIMIT 20;
