CREATE KEYSPACE IF NOT EXISTS solar_lr03_shmahailo
WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 2, 'datacenter2': 1}
AND durable_writes = true;

CREATE TABLE IF NOT EXISTS solar_lr03_shmahailo.telemetry_simple (
    device_id text,
    measured_at timestamp,
    region text,
    power_kw double,
    irradiance_w_m2 double,
    cloud_factor double,
    panel_tilt_deg int,
    efficiency_pct double,
    voltage_v double,
    current_a double,
    panel_temp_c double,
    weather_state text,
    PRIMARY KEY (device_id, measured_at)
) WITH CLUSTERING ORDER BY (measured_at DESC)
AND compression = {'class': 'LZ4Compressor'};

CREATE TABLE IF NOT EXISTS solar_lr03_shmahailo.telemetry_hourly (
    device_id text,
    bucket_hour timestamp,
    measured_at timestamp,
    region text,
    power_kw double,
    irradiance_w_m2 double,
    cloud_factor double,
    panel_tilt_deg int,
    efficiency_pct double,
    voltage_v double,
    current_a double,
    panel_temp_c double,
    weather_state text,
    PRIMARY KEY ((device_id, bucket_hour), measured_at)
) WITH CLUSTERING ORDER BY (measured_at DESC)
AND compression = {'class': 'LZ4Compressor'};

CREATE TABLE IF NOT EXISTS solar_lr03_shmahailo.telemetry_daily (
    device_id text,
    bucket_date date,
    measured_at timestamp,
    region text,
    power_kw double,
    irradiance_w_m2 double,
    cloud_factor double,
    panel_tilt_deg int,
    efficiency_pct double,
    voltage_v double,
    current_a double,
    panel_temp_c double,
    weather_state text,
    PRIMARY KEY ((device_id, bucket_date), measured_at)
) WITH CLUSTERING ORDER BY (measured_at DESC)
AND compression = {'class': 'LZ4Compressor'};

CREATE TABLE IF NOT EXISTS solar_lr03_shmahailo.hourly_aggregates (
    device_id text,
    bucket_date date,
    bucket_hour timestamp,
    sample_count int,
    sum_power_kw double,
    avg_power_kw double,
    min_power_kw double,
    max_power_kw double,
    PRIMARY KEY ((device_id, bucket_date), bucket_hour)
) WITH CLUSTERING ORDER BY (bucket_hour DESC)
AND compression = {'class': 'LZ4Compressor'};
