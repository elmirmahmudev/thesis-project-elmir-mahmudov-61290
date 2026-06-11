#!/usr/bin/env bash
# =============================================================================
# APPENDIX A — Benchmark Environment Setup Script
# Thesis: Relational and Non-Relational Databases: Tools and Architecture
#         for Migrating from One to Another — Performance Comparison
# =============================================================================
# Purpose : Installs and configures all five database engines used in the
#           YCSB performance benchmarks on Ubuntu 22.04 LTS.
# Hardware : Dell PowerEdge R740 — 2× Intel Xeon Gold 6248R, 192 GB DDR4
# Storage  : 4× 1.92 TB Samsung PM983 NVMe SSD (RAID-10, software)
# =============================================================================
 
set -euo pipefail
 
LOG="/var/log/db_benchmark_setup.log"
exec > >(tee -a "$LOG") 2>&1
 
echo "=== [$(date)] Starting benchmark environment setup ==="
 
# ---------------------------------------------------------------------------
# 0. System prerequisites
# ---------------------------------------------------------------------------
apt-get update -y
apt-get install -y \
    curl wget gnupg lsb-release apt-transport-https ca-certificates \
    software-properties-common openjdk-17-jre-headless python3 python3-pip \
    numactl sysstat iotop htop
 
# Kernel tuning for database benchmarks
cat >> /etc/sysctl.conf <<SYSCTL
# Benchmark tuning
vm.swappiness=1
vm.dirty_ratio=15
vm.dirty_background_ratio=5
net.core.somaxconn=65535
net.ipv4.tcp_max_syn_backlog=65535
SYSCTL
sysctl -p
 
# NVMe I/O scheduler (none = passthrough for NVMe)
for dev in /sys/block/nvme*; do
    echo "none" > "$dev/queue/scheduler" 2>/dev/null || true
done
 
# ---------------------------------------------------------------------------
# 1. PostgreSQL 15.4
# ---------------------------------------------------------------------------
echo "--- Installing PostgreSQL 15 ---"
curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc | gpg --dearmor -o /usr/share/keyrings/postgresql.gpg
echo "deb [signed-by=/usr/share/keyrings/postgresql.gpg] http://apt.postgresql.org/pub/repos/apt $(lsb_release -cs)-pgdg main" \
    > /etc/apt/sources.list.d/pgdg.list
apt-get update -y
apt-get install -y postgresql-15
 
# Apply benchmark configuration
PG_CONF="/etc/postgresql/15/main/postgresql.conf"
cat >> "$PG_CONF" <<PGCONF
# --- Benchmark settings (Thesis Chapter 4) ---
shared_buffers        = 48GB
work_mem              = 256MB
maintenance_work_mem  = 2GB
wal_level             = replica
synchronous_commit    = on          # durability ON (production-equivalent)
max_connections       = 500
checkpoint_completion_target = 0.9
wal_buffers           = 64MB
random_page_cost      = 1.1         # NVMe SSD
effective_cache_size  = 128GB
PGCONF
 
systemctl enable postgresql
systemctl start postgresql
echo "PostgreSQL 15 ready."
 
# ---------------------------------------------------------------------------
# 2. MySQL 8.0.34
# ---------------------------------------------------------------------------
echo "--- Installing MySQL 8.0 ---"
wget -q https://repo.mysql.com/mysql-apt-config_0.8.29-1_all.deb
DEBIAN_FRONTEND=noninteractive dpkg -i mysql-apt-config_0.8.29-1_all.deb
apt-get update -y
apt-get install -y mysql-server-8.0
 
MY_CONF="/etc/mysql/mysql.conf.d/benchmark.cnf"
cat > "$MY_CONF" <<MYCNF
[mysqld]
# --- Benchmark settings (Thesis Chapter 4) ---
innodb_buffer_pool_size   = 128G
innodb_buffer_pool_instances = 16
sync_binlog               = 1        # durability ON
innodb_flush_log_at_trx_commit = 1   # durability ON
innodb_flush_method       = O_DIRECT
innodb_io_capacity        = 20000    # NVMe SSD
innodb_io_capacity_max    = 40000
max_connections           = 500
innodb_log_file_size      = 2G
MYCNF
 
systemctl enable mysql
systemctl start mysql
echo "MySQL 8.0 ready."
 
# ---------------------------------------------------------------------------
# 3. MongoDB 7.0.2
# ---------------------------------------------------------------------------
echo "--- Installing MongoDB 7.0 ---"
curl -fsSL https://pgp.mongodb.com/server-7.0.asc | gpg --dearmor -o /usr/share/keyrings/mongodb-server-7.0.gpg
echo "deb [ arch=amd64,arm64 signed-by=/usr/share/keyrings/mongodb-server-7.0.gpg ] https://repo.mongodb.org/apt/ubuntu jammy/mongodb-org/7.0 multiverse" \
    > /etc/apt/sources.list.d/mongodb-org-7.0.list
apt-get update -y
apt-get install -y mongodb-org=7.0.2
 
cat > /etc/mongod.conf <<MONGOCNF
storage:
  dbPath: /var/lib/mongodb
  wiredTiger:
    engineConfig:
      cacheSizeGB: 64           # Thesis benchmark setting
net:
  port: 27017
  bindIp: 127.0.0.1
systemLog:
  destination: file
  path: /var/log/mongodb/mongod.log
  logAppend: true
replication:
  replSetName: "rs0"            # Replica set required for majority write concern
MONGOCNF
 
systemctl enable mongod
systemctl start mongod
sleep 5
# Initialize replica set (required for w:majority + j:true)
mongosh --eval 'rs.initiate({_id:"rs0", members:[{_id:0,host:"localhost:27017"}]})'
echo "MongoDB 7.0 ready."
 
# ---------------------------------------------------------------------------
# 4. Apache Cassandra 4.1.3  (3-node cluster — run on each node)
# ---------------------------------------------------------------------------
echo "--- Installing Apache Cassandra 4.1 ---"
echo "deb https://debian.cassandra.apache.org 41x main" > /etc/apt/sources.list.d/cassandra.sources.list
curl -fsSL https://downloads.apache.org/cassandra/KEYS | gpg --dearmor -o /usr/share/keyrings/cassandra.gpg
apt-get update -y
apt-get install -y cassandra
 
# cassandra.yaml — key benchmark parameters
CASS_YAML="/etc/cassandra/cassandra.yaml"
# These sed commands patch the key values from defaults
sed -i 's/^cluster_name:.*/cluster_name: "ThesisBenchmark"/' "$CASS_YAML"
sed -i 's/^# num_tokens:.*/num_tokens: 16/' "$CASS_YAML"
# Heap: 31 GB per node as per thesis Table 5
echo 'MAX_HEAP_SIZE="31G"'  >> /etc/cassandra/jvm-server.options
echo 'HEAP_NEWSIZE="4G"'    >> /etc/cassandra/jvm-server.options
 
systemctl enable cassandra
systemctl start cassandra
echo "Cassandra 4.1 ready (configure seeds in cassandra.yaml for multi-node)."
 
# ---------------------------------------------------------------------------
# 5. Redis 7.2.2
# ---------------------------------------------------------------------------
echo "--- Installing Redis 7.2 ---"
curl -fsSL https://packages.redis.io/gpg | gpg --dearmor -o /usr/share/keyrings/redis-archive-keyring.gpg
echo "deb [signed-by=/usr/share/keyrings/redis-archive-keyring.gpg] https://packages.redis.io/deb $(lsb_release -cs) main" \
    > /etc/apt/sources.list.d/redis.list
apt-get update -y
apt-get install -y redis=7.2.2-1rl1~jammy1
 
REDIS_CONF="/etc/redis/redis.conf"
sed -i 's/^# maxmemory .*/maxmemory 120gb/'          "$REDIS_CONF"
sed -i 's/^appendonly .*/appendonly yes/'             "$REDIS_CONF"
sed -i 's/^appendfsync .*/appendfsync everysec/'      "$REDIS_CONF"  # durability ON
 
systemctl enable redis-server
systemctl start redis-server
echo "Redis 7.2 ready."
 
# ---------------------------------------------------------------------------
# 6. YCSB 0.17.0 setup
# ---------------------------------------------------------------------------
echo "--- Installing YCSB 0.17.0 ---"
YCSB_DIR="/opt/ycsb-0.17.0"
wget -q "https://github.com/brianfrankcooper/YCSB/releases/download/0.17.0/ycsb-0.17.0.tar.gz" -P /tmp/
tar -xzf /tmp/ycsb-0.17.0.tar.gz -C /opt/
ln -sfn "$YCSB_DIR" /opt/ycsb
echo "YCSB 0.17.0 installed at /opt/ycsb."
 
echo "=== [$(date)] Setup complete. All engines installed. ==="
echo "Next step: run appendix_B_load_data.sh to populate the 50M-record dataset."
