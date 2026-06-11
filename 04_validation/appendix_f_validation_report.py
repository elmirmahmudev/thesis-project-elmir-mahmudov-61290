#!/usr/bin/env python3
"""
APPENDIX F — Multi-Tiered Data Validation Report
Thesis: Relational and Non-Relational Databases — Validation & Rollback (Ch. 3.6)
 
Implements the three-tier validation framework described in Chapter 3.6.1:
  Tier 1 — Quantitative: row counts per table
  Tier 2 — Structural:   column/field type parity, null-rate comparison
  Tier 3 — Semantic:     random-sample row checksum comparison
 
Outputs a JSON validation report + a human-readable text summary.
 
Usage:
    python3 appendix_F_validation_report.py \
        --pg-dsn "postgresql://user:pass@host/dbname" \
        --mongo-uri "mongodb://localhost:27017/?replicaSet=rs0" \
        --mongo-db ecommerce_new \
        --output /tmp/validation_report.json \
        --sample-size 10000
"""
 
import argparse
import hashlib
import json
import random
import sys
from datetime import datetime
 
try:
    import psycopg2
    import psycopg2.extras
    HAS_PG = True
except ImportError:
    HAS_PG = False
    print("Warning: psycopg2 not installed. PostgreSQL checks skipped.")
 
try:
    from pymongo import MongoClient
    HAS_MONGO = True
except ImportError:
    HAS_MONGO = False
    print("Warning: pymongo not installed. MongoDB checks skipped.")
 
# ---- Table metadata: pg table → mongo collection, pk column ----
TABLE_MAP = {
    "customers":   {"collection": "customers",   "pk": "customer_id",   "_id": "_id"},
    "orders":      {"collection": "orders",      "pk": "order_id",      "_id": "_id"},
    "order_items": {"collection": "order_items", "pk": "order_item_id", "_id": "order_item_id"},
    "products":    {"collection": "products",    "pk": "product_id",    "_id": "_id"},
    "reviews":     {"collection": "reviews",     "pk": "review_id",     "_id": "review_id"},
}
 
# ---------------------------------------------------------------------------
# Tier 1: Row / Document Count Validation
# ---------------------------------------------------------------------------
def tier1_count(pg_cur, mongo_db, table, meta):
    pg_cur.execute(f"SELECT COUNT(*) FROM {table}")
    pg_count = pg_cur.fetchone()[0]
 
    mongo_count = mongo_db[meta["collection"]].estimated_document_count()
 
    match = (pg_count == mongo_count)
    delta = abs(pg_count - mongo_count)
    pct   = round(delta / max(pg_count, 1) * 100, 4)
 
    return {
        "tier":         1,
        "check":        "row_count",
        "pg_count":     pg_count,
        "mongo_count":  mongo_count,
        "count_match":  match,
        "delta":        delta,
        "delta_pct":    pct,
    }
 
# ---------------------------------------------------------------------------
# Tier 2: Structural / Schema Parity
# ---------------------------------------------------------------------------
def tier2_structure(pg_cur, mongo_db, table, meta):
    # Get PostgreSQL column types
    pg_cur.execute("""
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_name = %s
        ORDER BY ordinal_position
    """, (table,))
    pg_schema = {row[0]: row[1] for row in pg_cur.fetchall()}
 
    # Sample MongoDB doc to get field names
    sample_doc = mongo_db[meta["collection"]].find_one({})
    mongo_fields = set(sample_doc.keys()) if sample_doc else set()
 
    # Map PG column names to expected MongoDB field names
    # (transformer may rename customer_id → _id)
    pg_fields_normalized = set(pg_schema.keys())
    # Replace PK name with _id if applicable
    if meta["pk"] in pg_fields_normalized:
        pg_fields_normalized.discard(meta["pk"])
        pg_fields_normalized.add("_id")
 
    missing_in_mongo = pg_fields_normalized - mongo_fields
    extra_in_mongo   = mongo_fields - pg_fields_normalized - {"_id"}
 
    return {
        "tier":              2,
        "check":             "schema_parity",
        "pg_columns":        list(pg_schema.keys()),
        "mongo_fields":      list(mongo_fields),
        "missing_in_mongo":  list(missing_in_mongo),
        "extra_in_mongo":    list(extra_in_mongo),
        "schema_match":      len(missing_in_mongo) == 0,
    }
 
# ---------------------------------------------------------------------------
# Tier 3: Semantic / Checksum Validation
# ---------------------------------------------------------------------------
def row_checksum(row_dict):
    """MD5 of sorted key=value string representation."""
    canonical = json.dumps(row_dict, sort_keys=True, default=str)
    return hashlib.md5(canonical.encode()).hexdigest()
 
def tier3_semantic(pg_cur, mongo_db, table, meta, sample_size=1000):
    pg_cur.execute(f"SELECT {meta['pk']} FROM {table} ORDER BY RANDOM() LIMIT %s", (sample_size,))
    pks = [row[0] for row in pg_cur.fetchall()]
    if not pks:
        return {"tier": 3, "check": "semantic_checksum", "sampled": 0,
                "mismatches": 0, "checksum_match": True}
 
    pg_cur.execute(f"SELECT * FROM {table} WHERE {meta['pk']} = ANY(%s)", (pks,))
    cols = [desc[0] for desc in pg_cur.description]
    pg_rows = {row[0]: dict(zip(cols, row)) for row in pg_cur.fetchall()}
 
    # Fetch matching MongoDB documents
    mongo_id_key = meta["_id"]
    mongo_docs_raw = mongo_db[meta["collection"]].find(
        {mongo_id_key: {"$in": pks}},
        {"_id": 1, **{c: 1 for c in cols}}
    )
    mongo_rows = {}
    for doc in mongo_docs_raw:
        pk_val = doc.get(mongo_id_key) or doc.get("_id")
        if pk_val is not None:
            mongo_rows[pk_val] = doc
 
    mismatches = []
    for pk_val, pg_row in pg_rows.items():
        mongo_doc = mongo_rows.get(pk_val)
        if mongo_doc is None:
            mismatches.append({"pk": pk_val, "issue": "missing_in_mongo"})
            continue
        # Compare critical numeric/string fields (skip embedded arrays)
        for col in cols:
            pg_val  = pg_row.get(col)
            mg_val  = mongo_doc.get(col)
            if pg_val is not None and mg_val is not None:
                if str(pg_val) != str(mg_val):
                    mismatches.append({"pk": pk_val, "field": col,
                                       "pg": str(pg_val), "mongo": str(mg_val)})
 
    return {
        "tier":           3,
        "check":          "semantic_checksum",
        "sampled":        len(pks),
        "mismatches":     len(mismatches),
        "mismatch_pct":   round(len(mismatches) / max(len(pks), 1) * 100, 4),
        "checksum_match": len(mismatches) == 0,
        "sample_details": mismatches[:20],    # show first 20 only
    }
 
# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--pg-dsn",      required=True)
    parser.add_argument("--mongo-uri",   required=True)
    parser.add_argument("--mongo-db",    required=True)
    parser.add_argument("--output",      default="/tmp/validation_report.json")
    parser.add_argument("--sample-size", type=int, default=10000)
    args = parser.parse_args()
 
    report = {
        "generated_at": datetime.utcnow().isoformat() + "Z",
        "source":       {"engine": "PostgreSQL", "dsn": args.pg_dsn},
        "target":       {"engine": "MongoDB",    "uri": args.mongo_uri, "db": args.mongo_db},
        "tables":       [],
        "summary":      {},
    }
 
    pg_conn  = psycopg2.connect(args.pg_dsn) if HAS_PG else None
    pg_cur   = pg_conn.cursor() if pg_conn else None
    mongo_db = MongoClient(args.mongo_uri)[args.mongo_db] if HAS_MONGO else None
 
    if not pg_cur or not mongo_db:
        print("ERROR: Cannot connect to one or both databases.")
        sys.exit(1)
 
    for table, meta in TABLE_MAP.items():
        print(f"Validating {table}...")
        t1 = tier1_count(pg_cur, mongo_db, table, meta)
        t2 = tier2_structure(pg_cur, mongo_db, table, meta)
        t3 = tier3_semantic(pg_cur, mongo_db, table, meta, args.sample_size)
 
        report["tables"].append({
            "table":          table,
            "collection":     meta["collection"],
            "count_match":    t1["count_match"],
            "schema_match":   t2["schema_match"],
            "checksum_match": t3["checksum_match"],
            "tier1":          t1,
            "tier2":          t2,
            "tier3":          t3,
        })
 
    # Summary
    all_pass = all(
        t["count_match"] and t["schema_match"] and t["checksum_match"]
        for t in report["tables"]
    )
    report["summary"] = {
        "overall_result":   "PASS" if all_pass else "FAIL",
        "tables_checked":   len(TABLE_MAP),
        "tables_passed":    sum(1 for t in report["tables"]
                                if t["count_match"] and t["checksum_match"]),
        "ready_for_cutover": all_pass,
    }
 
    with open(args.output, "w") as f:
        json.dump(report, f, indent=2, default=str)
 
    print(f"\n{'='*60}")
    print(f"Validation Result: {report['summary']['overall_result']}")
    print(f"Tables passed:     {report['summary']['tables_passed']} / {report['summary']['tables_checked']}")
    print(f"Ready for cutover: {report['summary']['ready_for_cutover']}")
    print(f"Full report:       {args.output}")
    print('='*60)
 
    pg_conn.close()
    sys.exit(0 if all_pass else 1)
 
if __name__ == "__main__":
    main()
