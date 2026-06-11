#!/usr/bin/env bash
# =============================================================================
# APPENDIX D — CDC-Based Live Migration: PostgreSQL → MongoDB
# Thesis: Relational and Non-Relational Databases — Migration Tools (Ch. 3)
# =============================================================================
# Implements the three-phase CDC migration approach described in Chapter 3.5.3.
# Uses Debezium (Kafka Connect) to capture the PostgreSQL WAL stream and
# produce change events, which a Node.js transformer consumes to apply writes
# to the MongoDB target with zero scheduled downtime.
#
# Phases:
#   Phase 1 — Initial bulk snapshot (pg_dump → parallel MongoDB import)
#   Phase 2 — Live CDC sync via Debezium connector
#   Phase 3 — Cutover: verify lag = 0, flip application connection string
# =============================================================================
 
set -euo pipefail
 
# ---- Configuration ----
PG_HOST="localhost"
PG_PORT=5432
PG_DB="ecommerce"
PG_USER="repl_user"
PG_PASS="repl_pass"
 
MONGO_URI="mongodb://localhost:27017/?replicaSet=rs0"
MONGO_DB="ecommerce_new"
 
KAFKA_BOOTSTRAP="localhost:9092"
KAFKA_CONNECT="http://localhost:8083"
CONNECTOR_NAME="pg-ecommerce-cdc"
TOPIC_PREFIX="cdc.ecommerce"
 
LOG_DIR="/var/log/migration"
mkdir -p "$LOG_DIR"
 
# =============================================================================
# PHASE 1: Bulk Snapshot
# =============================================================================
phase1_snapshot() {
    echo "[Phase 1] Starting bulk snapshot from PostgreSQL..."
 
    # Enable logical replication on PostgreSQL (must be done before snapshot)
    PGPASSWORD="$PG_PASS" psql -h "$PG_HOST" -U "$PG_USER" -d "$PG_DB" <<SQL
-- Create replication slot that Debezium will consume in Phase 2
SELECT pg_create_logical_replication_slot('debezium_slot', 'pgoutput')
WHERE NOT EXISTS (
    SELECT 1 FROM pg_replication_slots WHERE slot_name = 'debezium_slot'
);
 
-- Publication for all tables
CREATE PUBLICATION debezium_pub FOR ALL TABLES;
SQL
 
    # Export tables to JSONL using pg custom format + Python transformer
    echo "[Phase 1] Exporting tables to JSONL for MongoDB bulk import..."
    PGPASSWORD="$PG_PASS" pg_dump \
        -h "$PG_HOST" -U "$PG_USER" -d "$PG_DB" \
        --format=plain --no-owner --no-acl \
        --table=customers --table=orders --table=order_items \
        --table=products --table=reviews \
        > "/tmp/pg_snapshot.sql"
 
    python3 /opt/migration/sql_to_jsonl.py \
        --input /tmp/pg_snapshot.sql \
        --schema-map /opt/migration/schema_map.json \
        --output-dir /tmp/mongo_import/
 
    # Parallel bulk import to MongoDB
    echo "[Phase 1] Importing to MongoDB..."
    for collection in customers orders order_items products reviews; do
        mongoimport \
            --uri "$MONGO_URI" \
            --db "$MONGO_DB" \
            --collection "$collection" \
            --file "/tmp/mongo_import/${collection}.jsonl" \
            --type json \
            --numInsertionWorkers 16 \
            --batchSize 10000 \
            &
    done
    wait  # Wait for all parallel imports
 
    echo "[Phase 1] Bulk snapshot complete."
    # Record the LSN at snapshot end — Debezium will start from here
    SNAPSHOT_LSN=$(PGPASSWORD="$PG_PASS" psql -h "$PG_HOST" -U "$PG_USER" -d "$PG_DB" \
        -tAc "SELECT pg_current_wal_lsn();")
    echo "$SNAPSHOT_LSN" > /tmp/snapshot_lsn.txt
    echo "[Phase 1] Snapshot LSN: $SNAPSHOT_LSN"
}
 
# =============================================================================
# PHASE 2: Deploy Debezium CDC Connector
# =============================================================================
phase2_cdc_connector() {
    echo "[Phase 2] Deploying Debezium PostgreSQL connector..."
 
    # Register connector via Kafka Connect REST API
    curl -s -X POST "$KAFKA_CONNECT/connectors" \
        -H "Content-Type: application/json" \
        -d @- <<JSON
{
  "name": "$CONNECTOR_NAME",
  "config": {
    "connector.class":               "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max":                     "1",
    "database.hostname":             "$PG_HOST",
    "database.port":                 "$PG_PORT",
    "database.user":                 "$PG_USER",
    "database.password":             "$PG_PASS",
    "database.dbname":               "$PG_DB",
    "database.server.name":          "ecommerce",
    "slot.name":                     "debezium_slot",
    "publication.name":              "debezium_pub",
    "plugin.name":                   "pgoutput",
    "snapshot.mode":                 "never",
    "topic.prefix":                  "$TOPIC_PREFIX",
    "table.include.list":            "$PG_DB.customers,$PG_DB.orders,$PG_DB.order_items,$PG_DB.products,$PG_DB.reviews",
    "decimal.handling.mode":         "double",
    "time.precision.mode":           "isostring",
    "transforms":                    "route",
    "transforms.route.type":         "org.apache.kafka.connect.transforms.ReplaceField\$Value",
    "key.converter":                 "org.apache.kafka.connect.json.JsonConverter",
    "value.converter":               "org.apache.kafka.connect.json.JsonConverter"
  }
}
JSON
 
    echo "[Phase 2] Debezium connector registered. Starting MongoDB sink consumer..."
 
    # Start the Node.js transformer (see appendix_E_mongo_sink_transformer.js)
    node /opt/migration/appendix_E_mongo_sink_transformer.js \
        --bootstrap "$KAFKA_BOOTSTRAP" \
        --topic-prefix "$TOPIC_PREFIX" \
        --mongo-uri "$MONGO_URI" \
        --mongo-db "$MONGO_DB" \
        --schema-map /opt/migration/schema_map.json \
        >> "$LOG_DIR/cdc_transformer.log" 2>&1 &
 
    echo "[Phase 2] CDC sync running (PID $!). Monitor $LOG_DIR/cdc_transformer.log"
}
 
# =============================================================================
# PHASE 3: Validate and Cutover
# =============================================================================
phase3_cutover() {
    echo "[Phase 3] Validating replication lag and data integrity..."
 
    # Check consumer lag on all CDC topics
    while true; do
        LAG=$(kafka-consumer-groups.sh \
            --bootstrap-server "$KAFKA_BOOTSTRAP" \
            --describe --group mongo-sink-transformer \
            2>/dev/null | awk 'NR>1 {sum+=$5} END {print sum+0}')
        echo "[Phase 3] Current consumer lag: $LAG messages"
        if [ "$LAG" -le 10 ]; then
            echo "[Phase 3] Lag within acceptable threshold. Proceeding to validation."
            break
        fi
        sleep 10
    done
 
    # Run row-count validation (see appendix_F_validation_report.py for full checks)
    python3 /opt/migration/appendix_F_validation_report.py \
        --pg-dsn "postgresql://$PG_USER:$PG_PASS@$PG_HOST/$PG_DB" \
        --mongo-uri "$MONGO_URI" \
        --mongo-db "$MONGO_DB" \
        --output "/tmp/validation_report.json"
 
    VALIDATION_OK=$(python3 -c "
import json; r = json.load(open('/tmp/validation_report.json'))
print('OK' if all(t['count_match'] and t['checksum_match'] for t in r['tables']) else 'FAIL')
")
 
    if [ "$VALIDATION_OK" != "OK" ]; then
        echo "[Phase 3] VALIDATION FAILED — aborting cutover. Review /tmp/validation_report.json"
        exit 1
    fi
 
    echo "[Phase 3] Validation passed. Performing traffic cutover..."
    # Application connection string swap (update config/secrets manager)
    # This is environment-specific — shown here as a placeholder
    echo "UPDATE_APP_CONFIG: MONGO_URI=$MONGO_URI MONGO_DB=$MONGO_DB"
 
    # Pause and delete Debezium connector (source is now decommissioned)
    curl -s -X DELETE "$KAFKA_CONNECT/connectors/$CONNECTOR_NAME"
    echo "[Phase 3] CDC connector stopped. Migration complete."
}
 
# ---- Main ----
phase1_snapshot
phase2_cdc_connector
echo ""
echo "Phase 2 CDC sync is running in background."
echo "When ready to cut over, run: phase3_cutover"
echo "To check status: tail -f $LOG_DIR/cdc_transformer.log"
