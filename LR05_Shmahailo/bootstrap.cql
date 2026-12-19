CREATE KEYSPACE IF NOT EXISTS solar_lr05_shmahailo
WITH replication = {'class':'NetworkTopologyStrategy','datacenter1':1};

CREATE TABLE IF NOT EXISTS solar_lr05_shmahailo.telemetry_by_station (
    station text, sample_ms bigint, capacity_mw double, power_mw double,
    expected_mw double, temperature_c double, irradiance_w_m2 double,
    efficiency_pct double, voltage_kv double, frequency_hz double,
    cloud_fraction double, simulation_hour double, scenario text,
    PRIMARY KEY (station, sample_ms)
) WITH CLUSTERING ORDER BY (sample_ms DESC);

CREATE TABLE IF NOT EXISTS solar_lr05_shmahailo.events_by_station (
    station text, sample_ms bigint, event_type text, status int, scenario text,
    PRIMARY KEY (station, sample_ms, event_type)
) WITH CLUSTERING ORDER BY (sample_ms DESC, event_type ASC);
