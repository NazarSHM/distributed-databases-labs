USE solar_shmahailo;

-- The demo station and date are separate from the benchmark.
INSERT INTO readings_by_station
(station_id, measured_at, region, reading_day, power_kw, voltage_v, current_a, panel_temp_c)
VALUES ('DEMO_SHMAHAILO', '2026-12-17T10:00:00Z', 'Demo', '2026-12-17', 12.5, 385.0, 32.47, 42.0);

-- Same partition: demonstrate a small single-partition batch.
BEGIN UNLOGGED BATCH
    INSERT INTO readings_by_station
    (station_id, measured_at, region, reading_day, power_kw, voltage_v, current_a, panel_temp_c)
    VALUES ('DEMO_SHMAHAILO', '2026-12-17T10:10:00Z', 'Demo', '2026-12-17', 13.2, 388.0, 34.02, 43.0);
    INSERT INTO readings_by_station
    (station_id, measured_at, region, reading_day, power_kw, voltage_v, current_a, panel_temp_c)
    VALUES ('DEMO_SHMAHAILO', '2026-12-17T10:20:00Z', 'Demo', '2026-12-17', 14.0, 390.0, 35.90, 44.0);
APPLY BATCH;

SELECT station_id, measured_at, power_kw, voltage_v, current_a, panel_temp_c
FROM readings_by_station WHERE station_id = 'DEMO_SHMAHAILO';

SELECT COUNT(*) FROM readings_by_station WHERE station_id = 'DEMO_SHMAHAILO';

DESCRIBE TABLE readings_by_station;
DESCRIBE TABLE readings_by_region_date;
