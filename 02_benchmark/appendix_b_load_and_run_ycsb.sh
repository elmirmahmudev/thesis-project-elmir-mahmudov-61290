#!/usr/bin/env bash
# =============================================================================
# APPENDIX B — YCSB Data Load & Benchmark Execution Script
# Thesis: Relational and Non-Relational Databases — Performance Comparison
# =============================================================================
# Loads 50 million 1 KB records into each database engine and runs
# the six standard YCSB workloads (A–F) at production durability settings.
# Results are written to /results/ycsb/ as TSV files for post-processing.
# =============================================================================
 
set -euo pipefail
 
YCSB="/opt/ycsb/bin/ycsb"
RESULTS_DIR="/results/ycsb"
RECORD_COUNT=50000000     # 50 million records (~50 GB raw)
OPERATION_COUNT=5000000   # 5 million ops per workload run
THREADS=256               # Matches thesis Table 5 (256 worker threads)
 
mkdir -p "$RESULTS_DIR"
 
# ---------------------------------------------------------------------------
# Helper: run a single YCSB workload against a target binding
# ---------------------------------------------------------------------------
run_workload() {
    local binding="$1"   # e.g. jdbc, mongodb, cassandra-cql, redis
    local workload="$2"  # e.g. workloads/workloada
    local label="$3"     # e.g. postgresql_workloada
    local extra="${4:-}" # extra binding-specific properties
 
    echo "[$(date)] Running $label ..."
    "$YCSB" run "$binding" \
        -P "$workload" \
        -p recordcount="$RECORD_COUNT" \
        -p operationcount="$OPERATION_COUNT" \
        -p threadcount="$THREADS" \
        -p measurementtype=hdrhistogram \
        -p hdrhistogram.percentiles=50,95,99,99.9 \
        $extra \
        2>&1 | tee "$RESULTS_DIR/${label}.txt"
    echo "[$(date)] $label done."
}
 
# ---------------------------------------------------------------------------
# 1. PostgreSQL — load + all 6 workloads
# ---------------------------------------------------------------------------
echo "=== PostgreSQL ==="
PG_PROPS="-p db.driver=org.postgresql.Driver \
           -p db.url=jdbc:postgresql://localhost:5432/ycsb \
           -p db.user=ycsb \
           -p db.passwd=ycsb_pass \
           -p db.batchsize=1000"
 
# Load phase
"$YCSB" load jdbc -P workloads/workloada \
    -p recordcount="$RECORD_COUNT" -p threadcount=128 \
    $PG_PROPS 2>&1 | tee "$RESULTS_DIR/postgresql_load.txt"
 
for wl in a b c d e f; do
    run_workload "jdbc" "workloads/workload${wl}" "postgresql_workload${wl}" "$PG_PROPS"
done
 
# ---------------------------------------------------------------------------
# 2. MySQL — load + all 6 workloads
# ---------------------------------------------------------------------------
echo "=== MySQL ==="
MY_PROPS="-p db.driver=com.mysql.cj.jdbc.Driver \
           -p db.url=jdbc:mysql://localhost:3306/ycsb \
           -p db.user=ycsb \
           -p db.passwd=ycsb_pass \
           -p db.batchsize=1000"
 
"$YCSB" load jdbc -P workloads/workloada \
    -p recordcount="$RECORD_COUNT" -p threadcount=128 \
    $MY_PROPS 2>&1 | tee "$RESULTS_DIR/mysql_load.txt"
 
for wl in a b c d e f; do
    run_workload "jdbc" "workloads/workload${wl}" "mysql_workload${wl}" "$MY_PROPS"
done
 
# ---------------------------------------------------------------------------
# 3. MongoDB — load + all 6 workloads
# ---------------------------------------------------------------------------
echo "=== MongoDB ==="
MDB_PROPS="-p mongodb.url=mongodb://localhost:27017/?replicaSet=rs0 \
            -p mongodb.writeConcern=majority \
            -p mongodb.journal=true"
 
"$YCSB" load mongodb -P workloads/workloada \
    -p recordcount="$RECORD_COUNT" -p threadcount=128 \
    $MDB_PROPS 2>&1 | tee "$RESULTS_DIR/mongodb_load.txt"
 
for wl in a b c d e f; do
    run_workload "mongodb" "workloads/workload${wl}" "mongodb_workload${wl}" "$MDB_PROPS"
done
 
# ---------------------------------------------------------------------------
# 4. Apache Cassandra — load + all 6 workloads
# ---------------------------------------------------------------------------
echo "=== Cassandra ==="
CASS_PROPS="-p hosts=10.0.0.1,10.0.0.2,10.0.0.3 \
             -p cassandra.readconsistencylevel=LOCAL_QUORUM \
             -p cassandra.writeconsistencylevel=LOCAL_QUORUM"
 
"$YCSB" load cassandra-cql -P workloads/workloada \
    -p recordcount="$RECORD_COUNT" -p threadcount=256 \
    $CASS_PROPS 2>&1 | tee "$RESULTS_DIR/cassandra_load.txt"
 
for wl in a b c d e f; do
    run_workload "cassandra-cql" "workloads/workload${wl}" "cassandra_workload${wl}" "$CASS_PROPS"
done
 
# ---------------------------------------------------------------------------
# 5. Redis — load + all 6 workloads
# ---------------------------------------------------------------------------
echo "=== Redis ==="
RD_PROPS="-p redis.host=127.0.0.1 \
           -p redis.port=6379"
 
"$YCSB" load redis -P workloads/workloada \
    -p recordcount="$RECORD_COUNT" -p threadcount=128 \
    $RD_PROPS 2>&1 | tee "$RESULTS_DIR/redis_load.txt"
 
for wl in a b c d e f; do
    run_workload "redis" "workloads/workload${wl}" "redis_workload${wl}" "$RD_PROPS"
done
 
echo "=== [$(date)] All YCSB workloads complete. Results in $RESULTS_DIR ==="
echo "Next: run appendix_C_parse_results.py to extract ops/sec and percentile tables."
