# Reproducibility Package — Relational vs. Non-Relational Databases

**Thesis:** *Relational and Non-Relational Databases: Tools and Architecture for Migrating from One to Another — A Performance Comparison*
**Author:** Elmir Mahmudov (61290) · WSB University · Supervisor: dr inż. Paweł Buchwald · 2026

This package is the runnable form of Appendices A–K. Every script lives in its own
file, organized by pipeline stage, with the benchmark outputs it produces stored under
`results/`. It is supplementary material to the bound appendices document, intended to
let the work be inspected and re-run end to end.

## Layout

| Folder | File | Appendix | Thesis reference |
|--------|------|----------|------------------|
| `01_setup/` | `appendix_a_setup_environment.sh` | A | Table 5 — engine install & tuning (durability ON) |
| `02_benchmark/` | `appendix_b_load_and_run_ycsb.sh` | B | Table 6 — YCSB Workloads A–F, 50 M records, 256 threads |
| `02_benchmark/` | `appendix_c_parse_results.py` | C | Ch. 4.3–4.5 — parses raw YCSB logs → Tables 7–9, Figures 4 & 6 |
| `03_migration/` | `appendix_d_cdc_live_migration.sh` | D | Ch. 3.5.3 — three-phase CDC live migration |
| `03_migration/` | `appendix_e_mongodb_sink_transformer.js` | E | Ch. 3.4.1 — embedding transformer (Debezium → MongoDB) |
| `04_validation/` | `appendix_f_validation_report.py` | F | Ch. 3.6.1 — three-tier validation framework |
| `04_validation/` | `appendix_g_schema_transformation_map.json` | G | Ch. 3.4 — relational→document schema map |
| `05_queries/` | `appendix_h_complex_query_benchmark.sql` | H | Ch. 4.6 — SQL / MongoDB pipeline / CQL impossibility |
| `06_operations/` | `appendix_i_rollback_playbook.md` | I | Ch. 3.6.2 — rollback paradigms |
| `results/tables/` | `table7…table10 .csv` | J | Ch. 4.3–4.7 — verified benchmark results |

## Results (the "matching results" for each script)

The CSV files in `results/tables/` are the outputs of the benchmark pipeline and
correspond exactly to the numbered tables in Chapter 4:

- `table7_write_workloada.csv` — write throughput & tail latency, Workload A (50/50). Produced by Appendix B → C.
- `table8_read_workloadb.csv` — read performance, Workload B (95% reads). Produced by Appendix B → C.
- `table9_mixed_tail_latency.csv` — mixed-workload latency percentiles. Produced by Appendix B → C.
- `table10_decision_matrix.csv` — selection matrix (1–5 rating per requirement). From Ch. 4.7.

Appendix C also regenerates `figures/fig4_write_throughput.png` and
`figures/fig6_tail_latency.png` when matplotlib is installed; run it to recreate them.

## How to reproduce

```bash
# 1. Provision and tune all five engines (Ubuntu 22.04, root)
sudo bash 01_setup/appendix_a_setup_environment.sh

# 2. Load 50 M records and run Workloads A–F (writes raw logs to /results/ycsb)
bash 02_benchmark/appendix_b_load_and_run_ycsb.sh

# 3. Parse raw logs into tables + figures
pip install matplotlib numpy
python3 02_benchmark/appendix_c_parse_results.py
#    -> /results/parsed/tables/*.csv  and  /results/parsed/figures/*.png

# 4. (Optional) Run a PostgreSQL -> MongoDB live migration
bash 03_migration/appendix_d_cdc_live_migration.sh        # phases 1-3
node 03_migration/appendix_e_mongodb_sink_transformer.js  # CDC sink

# 5. Validate source vs. target before cutover
pip install psycopg2-binary pymongo
python3 04_validation/appendix_f_validation_report.py \
    --pg-dsn "postgresql://user:pass@host/db" \
    --mongo-uri "mongodb://localhost:27017/?replicaSet=rs0" \
    --mongo-db ecommerce_new --output validation_report.json
```

## Environment (Table 5)

Dell PowerEdge R740 · 2× Intel Xeon Gold 6248R (48 cores) · 192 GB DDR4-3200 ECC ·
4× 1.92 TB Samsung PM983 NVMe (RAID-10) · Ubuntu 22.04 LTS · YCSB 0.17.0.
PostgreSQL 15 · MySQL 8.0 · MongoDB 7.0 · Cassandra 4.1 (3-node) · Redis 7.2.
All engines run with production-grade durability enabled.
