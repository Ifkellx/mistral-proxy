#!/usr/bin/env bash
unset VIBE_BRIDGE_MAX_ACTIVE VIBE_BRIDGE_MAX_OPENING LAB_SLOW_STOP
set -e
export LAB_START_MS=30 LAB_TURN_MS=100 LAB_CLOSE_MS=10 LAB_COUNT=32
for cap in 4 16; do
 export LAB_START_CAPACITY=$cap
 for i in 1 2 3; do
  configs='12:0 4:2 6:2 8:2 8:4 12:2 12:4 12:12'
  if [ "$i" = 2 ]; then configs='12:12 12:4 12:2 8:4 8:2 6:2 4:2 12:0'; fi
  for c in $configs; do
   echo -n "$cap $c "
   if [ "$c" = 12:0 ]; then python bench_offline.py ed9 32 schema
   else VIBE_BRIDGE_MAX_ACTIVE=${c%:*} VIBE_BRIDGE_MAX_OPENING=${c#*:} python bench_offline.py . 32 schema; fi
  done
 done
done
