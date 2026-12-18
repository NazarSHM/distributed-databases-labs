CREATE KEYSPACE IF NOT EXISTS solar_lr03_shmahailo
WITH replication = {
  'class': 'NetworkTopologyStrategy',
  'datacenter1': 2,
  'datacenter2': 1
} AND durable_writes = true;
DESCRIBE KEYSPACE solar_lr03_shmahailo;
