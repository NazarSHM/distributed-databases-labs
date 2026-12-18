CREATE KEYSPACE IF NOT EXISTS solar_shmahailo
WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}
AND durable_writes = true;

CREATE TABLE IF NOT EXISTS solar_shmahailo.readings_by_station (
    station_id text,
    measured_at timestamp,
    region text,
    reading_day date,
    power_kw double,
    voltage_v double,
    current_a double,
    panel_temp_c double,
    PRIMARY KEY (station_id, measured_at)
) WITH CLUSTERING ORDER BY (measured_at DESC);

CREATE TABLE IF NOT EXISTS solar_shmahailo.weather_by_station (
    station_id text,
    reading_day date,
    measured_at timestamp,
    region text,
    irradiance_w_m2 double,
    ambient_temp_c double,
    cloud_factor double,
    PRIMARY KEY ((station_id, reading_day), measured_at)
) WITH CLUSTERING ORDER BY (measured_at DESC);

CREATE TABLE IF NOT EXISTS solar_shmahailo.daily_generation (
    station_id text,
    reading_day date,
    region text,
    samples int,
    energy_kwh double,
    mean_power_kw double,
    peak_power_kw double,
    PRIMARY KEY (station_id, reading_day)
) WITH CLUSTERING ORDER BY (reading_day DESC);

CREATE TABLE IF NOT EXISTS solar_shmahailo.regional_summary (
    region text,
    reading_day date,
    station_count int,
    samples int,
    energy_kwh double,
    mean_power_kw double,
    peak_power_kw double,
    PRIMARY KEY (region, reading_day)
) WITH CLUSTERING ORDER BY (reading_day DESC);

CREATE TABLE IF NOT EXISTS solar_shmahailo.readings_by_region_date (
    region text,
    reading_day date,
    station_id text,
    measured_at timestamp,
    power_kw double,
    voltage_v double,
    current_a double,
    panel_temp_c double,
    PRIMARY KEY ((region, reading_day), station_id, measured_at)
) WITH CLUSTERING ORDER BY (station_id ASC, measured_at DESC);
