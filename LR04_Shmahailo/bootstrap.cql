CREATE KEYSPACE IF NOT EXISTS solar_lr04_shmahailo
WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}
AND durable_writes = true;

CREATE TABLE IF NOT EXISTS solar_lr04_shmahailo.session_summaries (
  run_id text,
  device_id text,
  session_start timestamp,
  session_end timestamp,
  duration_seconds bigint,
  event_count bigint,
  total_energy_wh double,
  avg_power_w double,
  min_power_w int,
  max_power_w int,
  PRIMARY KEY ((run_id, device_id), session_start, session_end)
) WITH CLUSTERING ORDER BY (session_start DESC, session_end DESC);

-- Idempotent contributions: daily totals are calculated by aggregating
-- contributions keyed by the unique session, not by incrementing counters.
CREATE TABLE IF NOT EXISTS solar_lr04_shmahailo.daily_stats (
  run_id text,
  device_id text,
  event_day date,
  session_id text,
  event_count bigint,
  total_energy_wh double,
  PRIMARY KEY ((run_id, device_id, event_day), session_id)
);

CREATE TABLE IF NOT EXISTS solar_lr04_shmahailo.transaction_log (
  run_id text,
  transaction_id text,
  status text,
  participant_one_ready boolean,
  participant_two_ready boolean,
  payload text,
  updated_at timestamp,
  PRIMARY KEY ((run_id), transaction_id)
);

CREATE TABLE IF NOT EXISTS solar_lr04_shmahailo.transaction_events (
  run_id text,
  transaction_id text,
  sequence int,
  phase text,
  detail text,
  created_at timestamp,
  PRIMARY KEY ((run_id, transaction_id), sequence)
);

CREATE TABLE IF NOT EXISTS solar_lr04_shmahailo.anomalies (
  run_id text,
  device_id text,
  event_time timestamp,
  event_id text,
  rule text,
  details text,
  PRIMARY KEY ((run_id, device_id), event_time, event_id, rule)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC, rule ASC);
