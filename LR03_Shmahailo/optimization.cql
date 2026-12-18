CREATE MATERIALIZED VIEW IF NOT EXISTS solar_lr03_shmahailo.mv_hourly_by_irradiance AS
SELECT device_id, bucket_hour, measured_at, power_kw, irradiance_w_m2, cloud_factor, weather_state
FROM solar_lr03_shmahailo.telemetry_hourly
WHERE device_id IS NOT NULL AND bucket_hour IS NOT NULL AND measured_at IS NOT NULL
AND irradiance_w_m2 IS NOT NULL
PRIMARY KEY ((device_id, bucket_hour), irradiance_w_m2, measured_at)
WITH CLUSTERING ORDER BY (irradiance_w_m2 DESC, measured_at DESC)
AND compression = {'class': 'LZ4Compressor'};

CREATE MATERIALIZED VIEW IF NOT EXISTS solar_lr03_shmahailo.mv_hourly_by_cloud AS
SELECT device_id, bucket_hour, measured_at, power_kw, irradiance_w_m2, cloud_factor, weather_state
FROM solar_lr03_shmahailo.telemetry_hourly
WHERE device_id IS NOT NULL AND bucket_hour IS NOT NULL AND measured_at IS NOT NULL
AND cloud_factor IS NOT NULL
PRIMARY KEY ((device_id, bucket_hour), cloud_factor, measured_at)
WITH CLUSTERING ORDER BY (cloud_factor ASC, measured_at DESC)
AND compression = {'class': 'LZ4Compressor'};

CREATE INDEX IF NOT EXISTS hourly_weather_idx
ON solar_lr03_shmahailo.telemetry_hourly (weather_state);
