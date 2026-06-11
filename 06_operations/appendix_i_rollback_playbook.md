# APPENDIX I — Strategic Rollback Playbook
## Thesis: Relational and Non-Relational Databases — Ch. 3.6.2
 
This playbook documents the three rollback paradigms described in Chapter 3.6.2
of the thesis. It provides step-by-step operational procedures for each scenario.
 
---
 
## Rollback Tier 1 — Immediate Application Revert (< 5 minutes)
 
**When to use:** Validation failure detected within the first minutes of cutover.
The CDC stream is still running and the PostgreSQL source is still intact.
 
**Procedure:**
 
```bash
# Step 1: Flip application connection string back to PostgreSQL
# (Update your secrets manager / Kubernetes ConfigMap / .env)
export DB_URI="postgresql://user:pass@pg-primary:5432/ecommerce"
kubectl set env deployment/app DB_URI="$DB_URI"
 
# Step 2: Confirm zero traffic reaching MongoDB
mongosh --eval "db.currentOp()" | grep -c "active"  # expect 0
 
# Step 3: Verify PostgreSQL is still healthy + WAL slot not bloated
psql -c "SELECT slot_name, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS lag FROM pg_replication_slots;"
 
# Step 4: Keep Debezium connector running to allow re-attempt after fix
# Do NOT delete the replication slot unless abandoning the migration entirely
```
 
**Expected downtime:** ~30 seconds (config propagation + pod restart)  
**Data risk:** Zero — PostgreSQL was never taken offline
 
---
 
## Rollback Tier 2 — CDC Replay from Snapshot LSN (< 1 hour)
 
**When to use:** Data discrepancy detected after cutover. The MongoDB target
has inconsistencies but the PostgreSQL WAL replication slot (`debezium_slot`)
is still active and its retained WAL has not been purged.
 
**Procedure:**
 
```bash
# Step 1: Revert application to PostgreSQL (same as Tier 1, Steps 1–2)
 
# Step 2: Drop and recreate MongoDB collections to clean inconsistent state
mongosh "$MONGO_URI/$MONGO_DB" --eval "
  ['customers','orders','order_items','products','reviews'].forEach(c => {
    db[c].drop();
    print('Dropped: ' + c);
  });
"
 
# Step 3: Check snapshot LSN (recorded during Phase 1)
SNAPSHOT_LSN=$(cat /tmp/snapshot_lsn.txt)
echo "Will replay CDC from: $SNAPSHOT_LSN"
 
# Step 4: Re-run bulk snapshot import (same as Phase 1)
bash appendix_D_migration_cdc_debezium.sh phase1_snapshot
 
# Step 5: Reconfigure Debezium connector to replay from snapshot LSN
curl -s -X PUT "$KAFKA_CONNECT/connectors/$CONNECTOR_NAME/config" \
  -H "Content-Type: application/json" \
  -d "{
    \"snapshot.mode\": \"never\",
    \"slot.name\":     \"debezium_slot\"
  }"
 
# Step 6: Re-run validation report
python3 appendix_F_validation_report.py \
  --pg-dsn "$PG_DSN" \
  --mongo-uri "$MONGO_URI" \
  --mongo-db "$MONGO_DB" \
  --sample-size 50000 \
  --output /tmp/rollback_validation.json
 
cat /tmp/rollback_validation.json | python3 -c "
import json,sys; r=json.load(sys.stdin)
print('Result:', r['summary']['overall_result'])
"
```
 
**Expected downtime:** Zero additional (application already on PostgreSQL)  
**Recovery time:** 30–60 minutes depending on dataset size  
**Data risk:** Low — WAL slot must not have been dropped; check pg_replication_slots
 
---
 
## Rollback Tier 3 — Full Abort and Replication Slot Cleanup
 
**When to use:** Migration is fully abandoned. Cutover is not being reattempted.
The replication slot must be cleaned up to prevent PostgreSQL WAL disk bloat.
 
**Procedure:**
 
```bash
# Step 1: Stop and delete Debezium connector
curl -s -X DELETE "$KAFKA_CONNECT/connectors/$CONNECTOR_NAME"
echo "Connector deleted."
 
# Step 2: Drop replication slot on PostgreSQL
# WARNING: This is irreversible. Only do this if abandoning migration.
psql -U postgres -c "SELECT pg_drop_replication_slot('debezium_slot');"
 
# Step 3: Drop publication
psql -U postgres -d "$PG_DB" -c "DROP PUBLICATION IF EXISTS debezium_pub;"
 
# Step 4: Verify WAL is no longer retained
psql -c "SELECT slot_name FROM pg_replication_slots WHERE slot_name = 'debezium_slot';"
# Expected: (0 rows)
 
# Step 5: Archive MongoDB collections (do not drop — retain for forensics)
mongosh "$MONGO_URI/$MONGO_DB" --eval "
  ['customers','orders','order_items','products','reviews'].forEach(c => {
    db[c].renameCollection(c + '_abandoned_' + new Date().toISOString().slice(0,10));
  });
"
 
# Step 6: Document post-mortem
cat >> /var/log/migration/post_mortem.log <<NOTES
$(date -u) — Migration ABORTED (Tier 3 rollback)
Reason: [Fill in]
Replication slot dropped: YES
MongoDB collections archived with _abandoned_ prefix
WAL disk space freed: $(psql -tAc "SELECT pg_size_pretty(pg_database_size('$PG_DB'))")
NOTES
 
echo "Full rollback complete. PostgreSQL is sole source of truth."
```
 
---
 
## Rollback Decision Matrix
 
| Condition | Tier | Action |
|-----------|------|--------|
| Cutover < 5 min, lag = 0, minor anomaly | 1 | App config flip only |
| Cutover complete, checksum failures found | 2 | Re-snapshot + CDC replay |
| WAL slot dropped or retention exceeded | 2* | Restore from pg_dump backup first |
| Migration project cancelled | 3 | Full cleanup, archive Mongo |
| Production incident, immediate SLA breach | 1 → escalate | Revert first, investigate after |
 
---
 
## Monitoring Commands During Migration
 
```bash
# Watch Debezium connector status
watch -n 5 'curl -s http://localhost:8083/connectors/pg-ecommerce-cdc/status | python3 -m json.tool'
 
# Watch Kafka consumer lag (proxy for replication lag)
watch -n 10 'kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group mongo-sink-transformer | column -t'
 
# Watch PostgreSQL WAL retention size
watch -n 30 "psql -tAc \"SELECT slot_name, pg_size_pretty(
  pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS retained_wal
  FROM pg_replication_slots;\""
 
# Watch MongoDB write throughput
watch -n 5 'mongosh --eval "db.serverStatus().opcounters" --quiet'
```
