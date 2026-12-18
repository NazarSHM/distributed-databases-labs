#!/bin/sh
set -eu
f="${CASSANDRA_CONF:-/etc/cassandra}/cassandra.yaml"
test -f "$f"
# Cassandra 4.1 treats MV creation as experimental and disables it by default.
if grep -Eq '^[[:space:]#]*materialized_views_enabled:' "$f"; then
  sed -i -E 's/^[[:space:]#]*materialized_views_enabled:.*/materialized_views_enabled: true/' "$f"
else
  printf '\nmaterialized_views_enabled: true\n' >> "$f"
fi
test "$(grep -c '^materialized_views_enabled: true$' "$f")" -eq 1
grep '^materialized_views_enabled:' "$f"
