# ScyllaDB Hands-On Learning PoC (Podman on WSL2 Ubuntu)

A 3-node ScyllaDB cluster that you can build, load, benchmark, break and remove.

## Index

1. [Overview and conventions](#1-overview-and-conventions)
2. [Prerequisites](#2-prerequisites)
3. [Installation and cluster setup](#3-installation-and-cluster-setup)
4. [Database basics](#4-database-basics)
5. [Sample data](#5-sample-data)
6. [Data operations](#6-data-operations)
7. [ETL](#7-etl)
8. [Massive writes](#8-massive-writes)
9. [Performance testing](#9-performance-testing)
10. [Advanced features](#10-advanced-features)
11. [Final validation](#11-final-validation)
12. [Complete cleanup](#12-complete-cleanup)
13. [Recreate from scratch](#13-recreate-from-scratch)
14. [Troubleshooting](#14-troubleshooting)
15. [Best practices checklist](#15-best-practices-checklist)

---

## 1. Overview and conventions

| Label | Where to run it |
|---|---|
| **[WSL]** | Ubuntu shell in WSL2 |
| **[CQLSH]** | Inside `cqlsh` in container `scylla-node1` |
| **[CONTAINER]** | Inside a container, launched from WSL with `podman exec` or `podman run` |

```text
WSL2 Ubuntu
└── Podman network scylla-poc-net (10.89.42.0/24)
    ├── scylla-node1  10.89.42.11  dc1/rack1   (CQL published on 127.0.0.1:9042)
    ├── scylla-node2  10.89.42.12  dc1/rack2
    ├── scylla-node3  10.89.42.13  dc1/rack3
    └── client containers (Python loader/benchmark, cassandra-stress)
```

Three racks with replication factor (RF) 3 puts one copy of every row in each rack. This is what tablet keyspaces need for materialized views and secondary indexes.

The Python programs run in a container because the driver must reach every node's internal IP.

> This is a learning setup. It uses developer mode, shares one disk and has no authentication or TLS. Benchmark numbers are only comparable with each other on the same machine.

---

## 2. Prerequisites

Suggested: Windows 11 or 10 with WSL2, 4 or more CPU cores, 8 GB or more RAM for WSL, 20 GB free disk.

If WSL has less memory, create `%UserProfile%\.wslconfig` in Windows with the following, then run `wsl --shutdown` in PowerShell:

```ini
[wsl2]
memory=10GB
processors=6
```

**[WSL]** Install Podman and check the machine:

```bash
sudo apt-get update
sudo apt-get install -y podman uidmap slirp4netns netavark aardvark-dns
podman --version
nproc; free -h; df -h ~
podman info --format '{{.Host.Security.Rootless}} {{.Host.NetworkBackend}}'
```

Expected: a Podman version (4.9 or later on Ubuntu 24.04) and `true netavark`. If it shows `cni`, see [Troubleshooting](#14-troubleshooting).

---

## 3. Installation and cluster setup

### 3.1 Project folder and settings

**[WSL]** Every generated file lives in `~/scylla-poc`. Image names are fully qualified, so Podman never has to guess a registry.

```bash
mkdir -p ~/scylla-poc/{scripts,data,results,state}
cat > ~/scylla-poc/env.sh <<'EOF'
export POC="$HOME/scylla-poc"
export SCYLLA_IMAGE="${SCYLLA_IMAGE:-docker.io/scylladb/scylla:2026.4.0}"
export STRESS_IMAGE="docker.io/scylladb/cassandra-stress:3.21.1"
export PY_BASE="docker.io/library/python:3.13-slim"
export CLIENT_IMAGE="localhost/scylla-poc-client:1"
export NET="scylla-poc-net"
export LABEL="project=scylla-poc"
export IPS="10.89.42.11,10.89.42.12,10.89.42.13"
client() {
  podman run --rm -i --label "$LABEL" --network "$NET" \
    -e CONTACT="$IPS" -v "$POC/scripts:/app" -v "$POC/data:/data" \
    "$CLIENT_IMAGE" python "$@"
}
cql()  { podman exec -i scylla-node1 cqlsh 10.89.42.11 --request-timeout=600 "$@"; }
cqli() { podman exec -it scylla-node1 cqlsh 10.89.42.11; }
EOF
source ~/scylla-poc/env.sh

# Remember what existed before, so cleanup removes only what this PoC added
for i in "$SCYLLA_IMAGE" "$STRESS_IMAGE" "$PY_BASE"; do
  podman image exists "$i" && echo "$i"
done > "$POC/state/preexisting_images.txt"
cat /proc/sys/fs/aio-max-nr > "$POC/state/aio_before.txt"
```

Run `source ~/scylla-poc/env.sh` again in every new terminal.

### 3.2 Kernel setting

**[WSL]** ScyllaDB uses many asynchronous I/O slots, and three nodes can exhaust the default.

```bash
echo 'fs.aio-max-nr = 1048576' | sudo tee /etc/sysctl.d/99-scylla-poc.conf
sudo sysctl -p /etc/sysctl.d/99-scylla-poc.conf
```

A WSL restart may not reapply this file. If it does not, run the second command again.

### 3.3 Cluster start script

**[WSL]** Nodes join one at a time. Each must be `UN` (Up, Normal) before the next starts.

```bash
cat > ~/scylla-poc/scripts/up.sh <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
source "$HOME/scylla-poc/env.sh"

podman network exists "$NET" || \
  podman network create --label "$LABEL" --subnet 10.89.42.0/24 "$NET"

for n in 1 2 3; do
  name="scylla-node$n"
  if podman container exists "$name"; then
    podman start "$name" >/dev/null
  else
    podman volume exists "scylla-poc-data$n" || \
      podman volume create --label "$LABEL" "scylla-poc-data$n" >/dev/null
    podman run -d --name "$name" --hostname "$name" --label "$LABEL" \
      --network "$NET" --ip "10.89.42.1$n" \
      $([ "$n" = 1 ] && echo "-p 127.0.0.1:9042:9042") \
      -v "scylla-poc-data$n:/var/lib/scylla" \
      "$SCYLLA_IMAGE" \
      --smp 1 --memory 1G --overprovisioned 1 --developer-mode 1 \
      --seeds 10.89.42.11 \
      --endpoint-snitch GossipingPropertyFileSnitch \
      --dc dc1 --rack "rack$n" >/dev/null
  fi
  echo -n "Waiting for $name"
  for _ in $(seq 1 90); do
    if podman exec "$name" nodetool status 2>/dev/null | grep -q "^UN *10.89.42.1$n" \
       && podman exec "$name" cqlsh "10.89.42.1$n" -e "SELECT now() FROM system.local" >/dev/null 2>&1; then
      echo " ready"; continue 2
    fi
    echo -n "."; sleep 5
  done
  echo " FAILED"; podman logs --tail 50 "$name"; exit 1
done
podman exec scylla-node1 nodetool status
EOF
chmod +x ~/scylla-poc/scripts/up.sh
~/scylla-poc/scripts/up.sh
```

### 3.4 Client image

**[WSL]** This builds a small Python image with the ScyllaDB driver. Nothing is installed with `pip` on the host.

```bash
cat > ~/scylla-poc/Containerfile <<'EOF'
FROM docker.io/library/python:3.13-slim
RUN pip install --no-cache-dir "scylla-driver>=3.29,<4"
WORKDIR /app
EOF
podman build --layers=false --label "$LABEL" -t "$CLIENT_IMAGE" -f "$POC/Containerfile" "$POC"
```

### 3.5 Validate

**[WSL]**

```bash
podman ps --filter label=project=scylla-poc --format '{{.Names}}  {{.Status}}'
podman exec scylla-node1 nodetool status
cql -e "SELECT cluster_name, data_center, rack, release_version FROM system.local;"
cql -e "SHOW VERSION"
```

Expected: three containers `Up`, three `UN` lines in `rack1` to `rack3`, and the ScyllaDB version you chose. `release_version` in `system.local` reports the Cassandra compatibility version, so use `SHOW VERSION` for the ScyllaDB one.

---

## 4. Database basics

| Term | Meaning |
|---|---|
| Keyspace | Namespace that sets replication |
| Partition key | Decides which tablet, and so which nodes, hold a row |
| Clustering key | Sorts rows inside a partition |
| Tablet | A slice of a table that ScyllaDB can move and split (the default distribution) |

**Design tables around queries.** There are no joins, so data is often stored once per query pattern.

### 4.1 Keyspace, types and tables

**[WSL]** Create the schema file and apply it:

```bash
cat > ~/scylla-poc/scripts/schema.cql <<'EOF'
CREATE KEYSPACE IF NOT EXISTS shop
  WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3}
  AND tablets = {'enabled': true};
USE shop;

CREATE TYPE IF NOT EXISTS address (street text, city text, zip text);
CREATE TYPE IF NOT EXISTS order_item (product_id int, qty int, price decimal);

CREATE TABLE IF NOT EXISTS customers (
  customer_id int PRIMARY KEY,
  name text, email text, city text, segment text,
  signup_date date, loyalty boolean,
  tags set<text>, phones map<text,text>,
  address frozen<address>
);

CREATE TABLE IF NOT EXISTS products (
  category text, product_id int, name text, price decimal, stock int,
  PRIMARY KEY ((category), product_id)
);

CREATE TABLE IF NOT EXISTS orders_by_customer (
  customer_id int, order_ts timestamp, order_id uuid,
  status text, total decimal, items list<frozen<order_item>>,
  PRIMARY KEY ((customer_id), order_ts, order_id)
) WITH CLUSTERING ORDER BY (order_ts DESC, order_id ASC);

-- Time series: day bucket keeps partitions bounded; TWCS and TTL expire old data
CREATE TABLE IF NOT EXISTS sensor_readings (
  sensor_id int, day date, ts timestamp, temperature float, humidity float,
  PRIMARY KEY ((sensor_id, day), ts)
) WITH CLUSTERING ORDER BY (ts DESC)
  AND compaction = {'class': 'TimeWindowCompactionStrategy',
                    'compaction_window_unit': 'DAYS', 'compaction_window_size': 1}
  AND default_time_to_live = 2592000;

CREATE TABLE IF NOT EXISTS product_views (product_id int PRIMARY KEY, views counter);
EOF
cql < ~/scylla-poc/scripts/schema.cql
```

### 4.2 Explore

**[WSL]** Open an interactive shell with `cqli`, then run:

**[CQLSH]**

```sql
DESCRIBE KEYSPACES;
USE shop;
DESCRIBE TABLES;
DESCRIBE TABLE orders_by_customer;
SELECT uuid(), now(), toTimestamp(now()) FROM system.local;
EXIT;
```

Expected tables: `customers`, `orders_by_customer`, `product_views`, `products`, `sensor_readings`.

| Data type group | Examples |
|---|---|
| Numbers | `int`, `bigint`, `float`, `double`, `decimal`, `varint`, `counter` |
| Text and binary | `text`, `ascii`, `blob` |
| Time | `date`, `time`, `timestamp`, `timeuuid`, `duration` |
| Other | `boolean`, `uuid`, `inet` |
| Complex | `list`, `set`, `map`, `tuple`, user-defined types |

---

## 5. Sample data

The generator is deterministic, so later checks have exact expected values: 1,000 customers, 200 products, 5,000 orders and 4,800 sensor readings.

**[WSL]**

```bash
cat > ~/scylla-poc/scripts/db.py <<'EOF'
import os
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import TokenAwarePolicy, DCAwareRoundRobinPolicy

def connect(keyspace=None, cl=ConsistencyLevel.LOCAL_QUORUM):
    profile = ExecutionProfile(
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="dc1")),
        consistency_level=cl, request_timeout=30)
    cluster = Cluster(os.environ["CONTACT"].split(","),
                      execution_profiles={EXEC_PROFILE_DEFAULT: profile})
    return cluster, cluster.connect(keyspace)
EOF

cat > ~/scylla-poc/scripts/seed.py <<'EOF'
import uuid
from datetime import date, datetime, timedelta
from decimal import Decimal
from cassandra.concurrent import execute_concurrent_with_args
from db import connect

CITIES = ["Tokyo", "London", "Mumbai", "Berlin", "Austin"]
CATS = ["electronics", "books", "grocery", "toys", "apparel"]
STATUS = ["PLACED", "SHIPPED", "DELIVERED", "CANCELLED", "DELIVERED"]
NAMES = ["Asha", "Ben", "Chen", "Divya", "Emil", "Fatima", "George", "Hana"]

cluster, s = connect("shop")

def load(cql, rows):
    execute_concurrent_with_args(s, s.prepare(cql), rows, concurrency=64)

def money(x):
    return Decimal(f"{x:.2f}")

load("INSERT INTO customers (customer_id,name,email,city,segment,signup_date,loyalty,tags,phones,address) "
     "VALUES (?,?,?,?,?,?,?,?,?,?)",
     [(c, f"{NAMES[c % 8]}-{c}", f"user{c}@example.com", CITIES[c % 5],
       "premium" if c % 4 == 0 else "standard",
       date(2025, 1, 1) + timedelta(days=c % 365), c % 2 == 0,
       {"web", "mobile" if c % 3 == 0 else "email"}, {"home": f"+00-{c:06d}"},
       (f"{c} Main Street", CITIES[c % 5], f"{10000 + c}"))
      for c in range(1, 1001)])

load("INSERT INTO products (category,product_id,name,price,stock) VALUES (?,?,?,?,?)",
     [(CATS[(p - 1) % 5], p, f"Product-{p}", money(5 + p * 0.5), 100)
      for p in range(1, 201)])

def orders():
    for c in range(1, 1001):
        for k in range(5):
            amt = 20 + (c * 7 + k * 13) % 500
            yield (c, datetime(2026, 1, 1) + timedelta(days=30 * k, minutes=c),
                   uuid.uuid5(uuid.NAMESPACE_DNS, f"order-{c}-{k}"),
                   STATUS[k], money(amt), [(1 + (c + k) % 200, 1, money(amt))])

load("INSERT INTO orders_by_customer (customer_id,order_ts,order_id,status,total,items) "
     "VALUES (?,?,?,?,?,?)", list(orders()))

today = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
load("INSERT INTO sensor_readings (sensor_id,day,ts,temperature,humidity) VALUES (?,?,?,?,?)",
     [(n, today.date(), today + timedelta(minutes=m), 20 + (m % 10), 40 + (n % 30))
      for n in range(1, 21) for m in range(240)])

cluster.shutdown()
print("Seed complete")
EOF
client seed.py
```

**Validate** (**[WSL]**):

```bash
for t in customers products orders_by_customer sensor_readings; do
  echo "== $t"; cql -e "SELECT count(*) FROM shop.$t BYPASS CACHE;"
done
```

Expected: `1000`, `200`, `5000`, `4800`.

---

## 6. Data operations

Open `cqli` and run `USE shop;` first. All blocks in this section are **[CQLSH]** unless labelled otherwise.

### 6.1 CRUD

`INSERT` and `UPDATE` are both upserts: they write without reading first.

```sql
INSERT INTO customers (customer_id, name, city, segment, tags)
VALUES (5001, 'Test User', 'Tokyo', 'standard', {'web'});
SELECT customer_id, name, city, tags FROM customers WHERE customer_id = 5001;

UPDATE customers SET city = 'Berlin', tags = tags + {'vip'}, phones['work'] = '+00-999'
WHERE customer_id = 5001;
SELECT city, tags, phones FROM customers WHERE customer_id = 5001;

DELETE phones FROM customers WHERE customer_id = 5001;
DELETE FROM customers WHERE customer_id = 5001;
SELECT * FROM customers WHERE customer_id = 5001;

INSERT INTO customers (customer_id, name) VALUES (5002, 'Temporary') USING TTL 60;
SELECT TTL(name), WRITETIME(name) FROM customers WHERE customer_id = 5002;
DELETE FROM customers WHERE customer_id = 5002;
```

Expected: the row appears, then shows `Berlin` with tags `{'vip','web'}`, then returns 0 rows. The TTL is 60 or slightly less.

### 6.2 Filtering

```sql
SELECT order_ts, status, total FROM orders_by_customer WHERE customer_id = 1;

SELECT order_ts, total FROM orders_by_customer
WHERE customer_id = 1 AND order_ts >= '2026-03-01' LIMIT 3;

SELECT customer_id, order_ts FROM orders_by_customer PER PARTITION LIMIT 1 LIMIT 5;

-- Scans the whole table: acceptable for learning, avoid on hot paths
SELECT count(*) FROM customers WHERE city = 'Tokyo' ALLOW FILTERING;
```

Expected: customer 1 has 5 rows, newest first. The range returns 3 rows. Tokyo has `200`.

### 6.3 Indexes and materialized view

```sql
-- Global index: query by a non-key column across the cluster
CREATE INDEX IF NOT EXISTS customers_city_idx ON customers (city);

-- Local index: partition key is known, so only its replicas are read
CREATE INDEX IF NOT EXISTS orders_status_local_idx
  ON orders_by_customer ((customer_id), status);

CREATE MATERIALIZED VIEW IF NOT EXISTS customers_by_segment AS
  SELECT segment, customer_id, name, city FROM customers
  WHERE segment IS NOT NULL AND customer_id IS NOT NULL
  PRIMARY KEY ((segment), customer_id);
```

Indexes and views build in the background. **[WSL]** Check until the status is `SUCCESS`:

```bash
podman exec scylla-node1 nodetool viewbuildstatus shop customers_by_segment
```

**[CQLSH]**

```sql
SELECT count(*) FROM customers WHERE city = 'Tokyo';
SELECT total, status FROM orders_by_customer WHERE customer_id = 1 AND status = 'DELIVERED';
SELECT count(*) FROM customers_by_segment WHERE segment = 'premium';
```

Expected: `200`, 2 rows, `250`.

**Comparison** (**[WSL]**): the trace shows how much work each approach does.

```bash
cql <<'EOF'
TRACING ON;
SELECT customer_id FROM shop.customers WHERE city='Tokyo';
SELECT customer_id FROM shop.customers WHERE segment='premium' ALLOW FILTERING;
SELECT customer_id FROM shop.customers_by_segment WHERE segment='premium';
EOF
```

| Approach | Read cost | Extra write cost | Use when |
|---|---|---|---|
| Primary key | Lowest | None | Main query path |
| Local index | Low | Yes | Partition key known |
| Materialized view | Low | Yes, stores selected columns again | Frequent alternative query |
| Global index | Two steps: index, then base table | Yes | Occasional lookup by another column |
| `ALLOW FILTERING` | Full scan | None | Ad hoc or analytics |

### 6.4 Aggregation

Aggregate within one partition for speed. Full-table aggregates scan everything.

```sql
SELECT count(*), sum(total), min(total), max(total), avg(total)
FROM orders_by_customer WHERE customer_id = 1;

SELECT category, count(*), min(price), max(price), avg(price)
FROM products GROUP BY category;

SELECT max(temperature), avg(humidity) FROM sensor_readings
WHERE sensor_id = 1 AND day = toDate(now());
```

Expected for customer 1: `5`, `265.00`, `27.00`, `79.00`, `53.00`. Each category has 40 products, and `electronics` shows min `5.50`, max `103.00`, avg `54.25`. The sensor query returns values only on the UTC day you seeded.

### 6.5 Batches

Batches are for **atomicity**, not bulk loading.

```sql
-- Logged batch across tables: all statements eventually apply together
BEGIN BATCH
  INSERT INTO customers (customer_id, name, city) VALUES (6001, 'Batch User', 'Austin');
  INSERT INTO orders_by_customer (customer_id, order_ts, order_id, status, total)
  VALUES (6001, '2026-06-01', 11111111-1111-1111-1111-111111111111, 'PLACED', 10.00);
APPLY BATCH;

-- Unlogged single-partition batch: efficient, applied as one mutation
BEGIN UNLOGGED BATCH
  UPDATE products SET stock = 99 WHERE category = 'books' AND product_id = 2;
  UPDATE products SET stock = 98 WHERE category = 'books' AND product_id = 7;
APPLY BATCH;

SELECT product_id, stock FROM products WHERE category = 'books' AND product_id IN (2, 7);

-- Restore the seeded counts
DELETE FROM orders_by_customer WHERE customer_id = 6001;
DELETE FROM customers WHERE customer_id = 6001;
```

Expected: stock `99` and `98`.

---

## 7. ETL

### 7.1 CSV export and import with cqlsh

Good for small datasets. **[WSL]**

```bash
cql <<'EOF'
CREATE TABLE IF NOT EXISTS shop.products_copy (
  category text, product_id int, name text, price decimal, stock int,
  PRIMARY KEY ((category), product_id));
COPY shop.products (category,product_id,name,price,stock) TO '/tmp/products.csv' WITH HEADER=true;
COPY shop.products_copy (category,product_id,name,price,stock) FROM '/tmp/products.csv' WITH HEADER=true;
SELECT count(*) FROM shop.products_copy;
EOF
podman cp scylla-node1:/tmp/products.csv "$POC/data/products.csv"
head -5 "$POC/data/products.csv"
```

Expected: `200`.

### 7.2 Python pipeline: extract, transform, load

The source file is deliberately dirty: 100 negative amounts, 100 missing customer IDs and 10 duplicate rows. **[WSL]**

```bash
cat > ~/scylla-poc/scripts/etl.py <<'EOF'
import csv
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal
from cassandra.concurrent import execute_concurrent_with_args
from db import connect

SRC = "/data/raw_orders.csv"
COUNTRIES = [" in", "us ", "Gb", "DE"]

def make_source():
    rows = []
    for i in range(1, 10001):
        cents = 1000 + i
        rows.append([i, "" if i % 100 == 50 else 1 + i % 500, COUNTRIES[i % 4],
                     (date(2026, 1, 1) + timedelta(days=i % 10)).strftime("%d/%m/%Y"),
                     -cents if i % 100 == 0 else cents])
    with open(SRC, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["order_id", "customer_id", "country", "order_date", "amount_cents"])
        w.writerows(rows + rows[:10])

def extract():
    with open(SRC, newline="") as f:
        yield from csv.DictReader(f)

def transform(rows, rejects):
    for r in rows:
        if not r["customer_id"] or int(r["amount_cents"]) <= 0:
            rejects.append(r)
            continue
        d, m, y = map(int, r["order_date"].split("/"))
        yield (r["country"].strip().upper(), date(y, m, d), int(r["order_id"]),
               int(r["customer_id"]), Decimal(r["amount_cents"]).scaleb(-2))

make_source()
cluster, s = connect("shop")
s.execute("CREATE TABLE IF NOT EXISTS sales_by_country_day (country text, day date, "
          "order_id int, customer_id int, amount decimal, PRIMARY KEY ((country, day), order_id))")
s.execute("CREATE TABLE IF NOT EXISTS sales_summary (country text, day date, "
          "orders int, revenue decimal, PRIMARY KEY (country, day))")

rejects = []
clean = list(transform(extract(), rejects))
execute_concurrent_with_args(s, s.prepare(
    "INSERT INTO sales_by_country_day (country,day,order_id,customer_id,amount) VALUES (?,?,?,?,?)"),
    clean, concurrency=64)

# Aggregate unique orders, so duplicates are not counted twice
totals = defaultdict(lambda: [0, Decimal(0)])
for country, day, _, _, amount in {r[2]: r for r in clean}.values():
    totals[(country, day)][0] += 1
    totals[(country, day)][1] += amount
execute_concurrent_with_args(s, s.prepare(
    "INSERT INTO sales_summary (country,day,orders,revenue) VALUES (?,?,?,?)"),
    [(c, d, n, v) for (c, d), (n, v) in totals.items()])

with open("/data/rejects.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rejects[0].keys()))
    w.writeheader()
    w.writerows(rejects)

print(f"extracted={len(clean) + len(rejects)} loaded_rows={len(clean)} rejected={len(rejects)}")
cluster.shutdown()
EOF
client etl.py
cql -e "SELECT count(*), sum(amount) FROM shop.sales_by_country_day BYPASS CACHE;"
cql -e "SELECT sum(orders), sum(revenue) FROM shop.sales_summary;"
```

Expected:

```text
extracted=10010 loaded_rows=9810 rejected=200
9800 | 588000.00      (both queries)
```

9,810 writes produce 9,800 rows because duplicate primary keys overwrite. This makes the load safe to rerun.

---

## 8. Massive writes

The loader uses several processes, prepared statements, token-aware routing and bounded concurrency. Each row goes to a partition `(device_id, bucket)` of at most 100 rows.

**[WSL]**

```bash
cql <<'EOF'
CREATE KEYSPACE IF NOT EXISTS bench
  WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};
CREATE TABLE IF NOT EXISTS bench.events (
  device_id int, bucket int, seq bigint, value double, payload text,
  PRIMARY KEY ((device_id, bucket), seq));
EOF

cat > ~/scylla-poc/scripts/bulk.py <<'EOF'
import sys, time, multiprocessing as mp
from cassandra.concurrent import execute_concurrent_with_args
from db import connect

def worker(args):
    start, step, total = args
    cluster, s = connect("bench")
    stmt = s.prepare("INSERT INTO events (device_id,bucket,seq,value,payload) VALUES (?,?,?,?,?)")
    stmt.is_idempotent = True
    rows = ((i % 1000, i // 100000, i, i % 997 / 10, "x" * 100)
            for i in range(start, total, step))
    done = 0
    for ok, res in execute_concurrent_with_args(s, stmt, rows, concurrency=128,
                                                results_generator=True):
        done += 1
    cluster.shutdown()
    return done

if __name__ == "__main__":
    total = int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000
    procs = int(sys.argv[2]) if len(sys.argv) > 2 else 4
    t = time.time()
    with mp.get_context("spawn").Pool(procs) as pool:
        written = sum(pool.map(worker, [(p, procs, total) for p in range(procs)]))
    el = time.time() - t
    print(f"written={written:,} seconds={el:.1f} rows_per_sec={written/el:,.0f}")
EOF

client bulk.py 100000 4     # quick smoke test
client bulk.py 2000000 4    # 2 million rows, includes the first 100,000 again
```

Watch resources in a second terminal (**[WSL]**):

```bash
podman stats scylla-node1 scylla-node2 scylla-node3
```

**Validate** (**[WSL]**). Counting millions of rows is a full scan and can take minutes:

```bash
cql -e "SELECT count(*) FROM bench.events BYPASS CACHE USING TIMEOUT 10m;"
cql -e "SELECT count(*) FROM bench.events WHERE device_id=7 AND bucket=0;"
podman exec scylla-node1 nodetool flush bench
podman exec scylla-node1 nodetool tablestats bench.events | grep -E 'SSTable count|Space used|partition'
podman exec scylla-node1 du -sh /var/lib/scylla/data/bench
```

Expected: `2000000` and `100`. If the disk or time budget is tight, use a smaller total.

---

## 9. Performance testing

### 9.1 Python benchmark: latency and throughput

**[WSL]**

```bash
cat > ~/scylla-poc/scripts/bench.py <<'EOF'
import argparse, random, time, threading, multiprocessing as mp
from cassandra import ConsistencyLevel as CL
from cassandra.query import SimpleStatement
from db import connect

def worker(a, idx):
    cluster, s = connect("bench", getattr(CL, a.cl))
    w = s.prepare("INSERT INTO kv (id,payload) VALUES (?,?)")
    r = s.prepare("SELECT payload FROM kv WHERE id=?")
    sem = threading.Semaphore(a.concurrency)
    lat, errors = [], []
    n = a.ops // a.procs
    begin = time.time()
    for i in range(n):
        is_write = a.mode == "write" or (a.mode == "mixed" and random.random() < 0.5)
        key = idx * n + i if a.mode == "write" else random.randrange(a.ops)
        if a.unprepared:
            stmt = (SimpleStatement(
                f"INSERT INTO kv (id,payload) VALUES ({key},'{'y'*200}')" if is_write
                else f"SELECT payload FROM kv WHERE id={key}",
                consistency_level=getattr(CL, a.cl)),)
        else:
            stmt = (w, (key, "y" * 200)) if is_write else (r, (key,))
        sem.acquire()
        t0 = time.perf_counter()
        fut = s.execute_async(*stmt)
        def ok(_, t0=t0):
            lat.append((time.perf_counter() - t0) * 1000)
            sem.release()
        def err(e):
            errors.append(type(e).__name__)
            sem.release()
        fut.add_callbacks(ok, err)
    for _ in range(a.concurrency):
        sem.acquire()
    end = time.time()
    cluster.shutdown()
    return lat, len(errors), begin, end

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["write", "read", "mixed"])
    p.add_argument("--ops", type=int, default=200000)
    p.add_argument("--procs", type=int, default=2)
    p.add_argument("--concurrency", type=int, default=32)
    p.add_argument("--cl", default="LOCAL_QUORUM", choices=["ONE", "LOCAL_QUORUM", "ALL"])
    p.add_argument("--unprepared", action="store_true")
    a = p.parse_args()
    with mp.get_context("spawn").Pool(a.procs) as pool:
        out = pool.starmap(worker, [(a, i) for i in range(a.procs)])
    lat = sorted(x for o in out for x in o[0])
    secs = max(o[3] for o in out) - min(o[2] for o in out)
    pct = lambda q: lat[min(len(lat) - 1, int(q * len(lat)))] if lat else 0
    print(f"{a.mode:5} cl={a.cl:12} prepared={not a.unprepared!s:5} ok={len(lat)} "
          f"err={sum(o[1] for o in out)} ops/s={len(lat)/secs:,.0f} "
          f"p50={pct(.5):.2f}ms p95={pct(.95):.2f}ms p99={pct(.99):.2f}ms")
EOF

cql -e "CREATE TABLE IF NOT EXISTS bench.kv (id bigint PRIMARY KEY, payload text);"

{
  for cl in ONE LOCAL_QUORUM ALL; do client bench.py write --cl $cl; done
  podman exec scylla-node1 nodetool flush bench
  for cl in ONE LOCAL_QUORUM ALL; do client bench.py read --cl $cl; done
  client bench.py mixed
  client bench.py read --unprepared
} 2>&1 | tee "$POC/results/bench.txt"
```

### 9.2 Batch versus individual writes

**[WSL]**

```bash
cat > ~/scylla-poc/scripts/batch_compare.py <<'EOF'
import time
from cassandra.query import BatchStatement, BatchType
from cassandra.concurrent import execute_concurrent, execute_concurrent_with_args
from db import connect

cluster, s = connect("bench")
ins = s.prepare("INSERT INTO events (device_id,bucket,seq,value,payload) VALUES (?,?,?,?,?)")
N, SIZE = 20000, 20

def rows(bucket, same_partition):
    return [((i // SIZE) if same_partition else i % 1000, bucket, i, 1.0, "z" * 100)
            for i in range(N)]

def batched(data, kind):
    out = []
    for i in range(0, N, SIZE):
        b = BatchStatement(batch_type=kind)
        for r in data[i:i + SIZE]:
            b.add(ins, r)
        out.append((b, ()))
    return out

def timed(label, fn):
    t = time.time()
    fn()
    print(f"{label:34} {N / (time.time() - t):>10,.0f} rows/s")

a, b, c = rows(-1, False), batched(rows(-2, True), BatchType.UNLOGGED), batched(rows(-3, False), BatchType.LOGGED)
timed("individual concurrent", lambda: execute_concurrent_with_args(s, ins, a, concurrency=64))
timed("unlogged, one partition per batch", lambda: execute_concurrent(s, b, concurrency=16))
timed("logged, many partitions per batch", lambda: execute_concurrent(s, c, concurrency=16))
s.execute("SELECT now() FROM system.local")
cluster.shutdown()
EOF
client batch_compare.py | tee "$POC/results/batch.txt"
```

This writes 60,000 extra rows into buckets `-1` to `-3`, so `bench.events` then holds 2,060,000 rows.

### 9.3 cassandra-stress

It is no longer bundled in the server image, so use the standalone image. **[WSL]**

```bash
stress() {
  podman run --rm --label "$LABEL" --network "$NET" "$STRESS_IMAGE" "$@" \
    -node 10.89.42.11,10.89.42.12,10.89.42.13
}
SCHEMA='replication(strategy=NetworkTopologyStrategy,replication_factor=3)'
stress write n=500000 cl=LOCAL_QUORUM -schema "$SCHEMA" -mode native cql3 -rate threads=64 \
  | tee "$POC/results/stress_write.txt"
stress read n=500000 cl=LOCAL_QUORUM -mode native cql3 -rate threads=64 \
  | tee "$POC/results/stress_read.txt"
stress mixed 'ratio(write=1,read=3)' duration=2m cl=LOCAL_QUORUM -pop 'seq=1..500000' \
  -mode native cql3 -rate threads=64 | tee "$POC/results/stress_mixed.txt"
```

### 9.4 Server-side metrics

**[WSL]**

```bash
podman stats --no-stream scylla-node1 scylla-node2 scylla-node3
podman exec scylla-node1 nodetool proxyhistograms
podman exec scylla-node1 nodetool tablehistograms bench kv
podman exec scylla-node1 nodetool compactionstats
podman exec scylla-node1 sh -c 'curl -s http://$(hostname -i):9180/metrics | grep -E "^scylla_reactor_utilization"'
```

For dashboards, the separate ScyllaDB Monitoring Stack (Prometheus and Grafana) is the recommended tool. It is left out to keep this PoC small.

### 9.5 Record and compare

No figures are given here because they depend on your hardware. Run each test three times and record the middle result.

| Test | ops/s | p50 ms | p95 ms | p99 ms | Errors |
|---|---|---|---|---|---|
| write ONE | | | | | |
| write LOCAL_QUORUM | | | | | |
| write ALL | | | | | |
| read ONE | | | | | |
| read LOCAL_QUORUM | | | | | |
| read ALL | | | | | |
| mixed LOCAL_QUORUM | | | | | |
| read unprepared | | | | | |

What to expect, and check against your results:

- Stronger consistency waits for more replicas, so latency usually rises from ONE to QUORUM to ALL.
- Prepared statements avoid repeated parsing and enable token-aware routing.
- Large multi-partition logged batches add coordinator work and are usually slowest.
- A client limited by CPU hides server differences. Try `--procs 4` and watch `podman stats`.

---

## 10. Advanced features

### 10.1 Partitioning and data placement

**[WSL]**

```bash
cql -e "SELECT customer_id, token(customer_id) FROM shop.customers LIMIT 5;"
podman exec scylla-node1 nodetool getendpoints shop customers 42
cql -e "SELECT table_name, tablet_count FROM system.tablets WHERE keyspace_name='shop' ALLOW FILTERING;"   # one row per tablet
podman exec scylla-node1 nodetool toppartitions bench events 5000
```

Expected: three endpoints for key 42. `toppartitions` shows results only if traffic runs during the 5 seconds.

Good partition keys have many values, spread traffic evenly and keep partitions bounded. Avoid keys such as `country` or `today` for heavy writes.

### 10.2 Replication

**[WSL]** Compare RF 1 with RF 3:

```bash
cql <<'EOF'
CREATE KEYSPACE IF NOT EXISTS rf1 WITH replication = {'class':'NetworkTopologyStrategy','dc1':1};
CREATE TABLE IF NOT EXISTS rf1.t (id int PRIMARY KEY, v text);
INSERT INTO rf1.t (id,v) VALUES (1,'a');
DESCRIBE KEYSPACE shop;
EOF
podman exec scylla-node1 nodetool getendpoints rf1 t 1     # one address
podman exec scylla-node1 nodetool getendpoints shop customers 1   # three addresses
```

### 10.3 Consistency levels and failure test

With RF 3, QUORUM is 2. Reads and writes overlap, giving strong consistency, when `R + W > RF`.

**[WSL]** Stop one node, then two:

```bash
q() { cql -e "CONSISTENCY $1; SELECT name FROM shop.customers WHERE customer_id=1;" 2>&1 | tail -4; }

podman stop scylla-node3; sleep 20
podman exec scylla-node1 nodetool status
for l in ONE QUORUM ALL; do echo "== $l"; q $l; done

podman stop scylla-node2; sleep 20
for l in ONE QUORUM; do echo "== $l"; q $l; done

~/scylla-poc/scripts/up.sh
podman exec scylla-node1 nodetool cluster repair shop
```

| Nodes down | ONE | QUORUM | ALL |
|---|---|---|---|
| 0 | OK | OK | OK |
| 1 | OK | OK | Fails |
| 2 | OK | Fails | Fails |

Schema changes need a majority of nodes (Raft), so avoid them while two are down. Tablet keyspaces are repaired with `nodetool cluster repair`.

### 10.4 Lightweight transactions (compare-and-set)

**[CQLSH]**

```sql
USE shop;
DELETE FROM customers WHERE customer_id = 9001 IF EXISTS;
INSERT INTO customers (customer_id, name) VALUES (9001, 'First') IF NOT EXISTS;
INSERT INTO customers (customer_id, name) VALUES (9001, 'Second') IF NOT EXISTS;
UPDATE customers SET name = 'Third' WHERE customer_id = 9001 IF name = 'First';
DELETE FROM customers WHERE customer_id = 9001 IF EXISTS;
```

Expected `[applied]`: the first insert `True`, the second `False`, the update `True`. LWT needs extra round trips, so use it only where required.

### 10.5 Counters, CDC and compaction

**[CQLSH]**

```sql
UPDATE product_views SET views = views + 1 WHERE product_id = 1;
UPDATE product_views SET views = views + 1 WHERE product_id = 1;
UPDATE product_views SET views = views + 1 WHERE product_id = 1;
SELECT * FROM product_views WHERE product_id = 1;

-- Change Data Capture
CREATE TABLE IF NOT EXISTS events_cdc (id int PRIMARY KEY, v text) WITH cdc = {'enabled': true};
INSERT INTO events_cdc (id, v) VALUES (1, 'a');
UPDATE events_cdc SET v = 'b' WHERE id = 1;
DELETE FROM events_cdc WHERE id = 1;
SELECT "cdc$time", "cdc$operation", id, v FROM events_cdc_scylla_cdc_log;

-- Incremental Compaction Strategy, plus compression
ALTER TABLE products WITH compaction = {'class': 'IncrementalCompactionStrategy'}
  AND compression = {'sstable_compression': 'ZstdWithDictsCompressor'};
```

Expected: `views = 3` on the first run (counters are not idempotent) and at least 3 CDC rows.

| Compaction | Typical use |
|---|---|
| Incremental (ICS) | General purpose, lower space overhead |
| Leveled (LCS) | Read-heavy with frequent updates |
| Time window (TWCS) | Time series with TTL |
| Size tiered (STCS) | Write-heavy, Cassandra-compatible behaviour |

### 10.6 Snapshots

**[WSL]**

```bash
podman exec scylla-node1 nodetool snapshot -t poc_snap shop
podman exec scylla-node1 nodetool listsnapshots
podman exec scylla-node1 nodetool clearsnapshot -t poc_snap
```

A snapshot covers only the node where it runs.

---

## 11. Final validation

**[WSL]**

```bash
cat > ~/scylla-poc/scripts/validate.sh <<'EOF'
#!/usr/bin/env bash
source "$HOME/scylla-poc/env.sh"
fail=0
check() {
  got=$(cql -e "$2" | sed -n '4p' | tr -d ' ')
  if [ "$got" = "$3" ]; then echo "PASS $1 ($got)"; else echo "FAIL $1: got '$got', want '$3'"; fail=1; fi
}
up=$(podman exec scylla-node1 nodetool status | grep -c '^UN')
if [ "$up" = 3 ]; then echo "PASS nodes up (3)"; else echo "FAIL nodes up: $up"; fail=1; fi
check customers "SELECT count(*) FROM shop.customers" 1000
check products  "SELECT count(*) FROM shop.products" 200
check orders    "SELECT count(*) FROM shop.orders_by_customer" 5000
check etl_rows  "SELECT count(*) FROM shop.sales_by_country_day" 9800
check etl_sum   "SELECT sum(amount) FROM shop.sales_by_country_day" 588000.00
check bulk_part "SELECT count(*) FROM bench.events WHERE device_id=7 AND bucket=0" 100
exit $fail
EOF
chmod +x ~/scylla-poc/scripts/validate.sh
~/scylla-poc/scripts/validate.sh
```

Expected: every line starts with `PASS`.

---

## 12. Complete cleanup

This removes only this PoC's resources. It does **not** run `podman system prune`, so your other containers stay untouched. Copy `~/scylla-poc/results` elsewhere first if you want to keep it.

**[WSL]**

```bash
cat > /tmp/scylla-poc-cleanup.sh <<'EOF'
#!/usr/bin/env bash
set -u
source "$HOME/scylla-poc/env.sh" 2>/dev/null || { echo "Nothing to clean"; exit 0; }

# Containers (and their anonymous volumes)
for c in $(podman ps -aq --filter "label=$LABEL") scylla-node1 scylla-node2 scylla-node3; do
  podman rm -f -v "$c" 2>/dev/null
done
# Named volumes and network
for n in 1 2 3; do podman volume rm "scylla-poc-data$n" 2>/dev/null; done
podman network rm "$NET" 2>/dev/null
# Images: keep any that existed before the PoC
podman rmi "$CLIENT_IMAGE" 2>/dev/null
for i in "$SCYLLA_IMAGE" "$STRESS_IMAGE" "$PY_BASE"; do
  grep -qxF "$i" "$POC/state/preexisting_images.txt" || podman rmi "$i" 2>/dev/null
done
# Kernel setting
sudo rm -f /etc/sysctl.d/99-scylla-poc.conf
[ -s "$POC/state/aio_before.txt" ] && sudo sysctl -w fs.aio-max-nr="$(cat "$POC/state/aio_before.txt")"
# Generated files
rm -rf "$HOME/scylla-poc"
echo "Cleanup complete"
EOF
bash /tmp/scylla-poc-cleanup.sh && rm -f /tmp/scylla-poc-cleanup.sh
```

**Verify** (**[WSL]**). Each command should print nothing, apart from images you had before:

```bash
podman ps -a --filter label=project=scylla-poc -q
podman volume ls -q | grep scylla-poc
podman network ls -q --filter name=scylla-poc
podman images --format '{{.Repository}}:{{.Tag}}' | grep -E 'scylla|python:3.13'
ls -d ~/scylla-poc /etc/sysctl.d/99-scylla-poc.conf 2>/dev/null
```

Podman itself stays installed. If you installed it only for this PoC, remove it with `sudo apt-get remove podman`. If you created `.wslconfig` in section 2, revert it in Windows.

---

## 13. Recreate from scratch

After cleanup, repeat these in order:

1. Section 3: folder, settings, kernel setting, cluster and client image.
2. Section 4.1: schema.
3. Section 5: sample data.
4. Sections 6 to 10: exercises, as needed.
5. Section 11: validation (needs sections 5, 7 and 8).

To pause without losing data (**[WSL]**):

```bash
podman stop scylla-node3 scylla-node2 scylla-node1
# later
source ~/scylla-poc/env.sh && ~/scylla-poc/scripts/up.sh
```

---

## 14. Troubleshooting

| Symptom | What to do |
|---|---|
| Node exits at start, log mentions AIO | Reapply section 3.2, then run `up.sh` |
| Node is killed or never becomes `UN` | Give WSL more memory; check `podman logs scylla-node1` |
| `short-name resolution` error | Use the fully qualified names from `env.sh` |
| Image tag not found | Set another release before sourcing, e.g. `export SCYLLA_IMAGE=docker.io/scylladb/scylla:2026.3.6` |
| Network backend shows `cni` | On a new Podman install with nothing to keep, `podman system reset` can switch it. **This deletes all Podman data** |
| Subnet already in use | Change `10.89.42` everywhere in `env.sh`, `up.sh` and `validate.sh` |
| Client cannot connect | Confirm three `UN` nodes and use the `client` function |
| `count(*)` times out | Add `USING TIMEOUT 10m`, or count one partition |
| Write timeouts during load | Lower processes or `concurrency` |

---

## 15. Best practices checklist

- Model tables around queries, with bounded and evenly spread partitions.
- Use `NetworkTopologyStrategy`, RF 3 and one rack per replica. Keep tablets enabled.
- Use `LOCAL_QUORUM` by default, and lower it only where stale reads are acceptable.
- Use shard-aware ScyllaDB drivers, prepared statements, token-aware routing and bounded concurrency.
- Avoid `ALLOW FILTERING`, large multi-partition batches and heavy deletes on hot paths.
- In production, leave developer mode off, use XFS on local NVMe and tune the host with ScyllaDB's setup tools.
- Enable authentication, authorization and TLS in production.
- Run repairs, take backups and monitor with ScyllaDB Manager and the Monitoring Stack.
