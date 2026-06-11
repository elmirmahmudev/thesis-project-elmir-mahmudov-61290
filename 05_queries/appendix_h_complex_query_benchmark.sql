-- =============================================================================
-- APPENDIX H — Complex Multi-Entity Query Benchmark
-- Thesis: Relational and Non-Relational Databases — Ch. 4.6
-- =============================================================================
-- Contains the exact SQL, MongoDB Aggregation Pipeline, and CQL approaches
-- used in Section 4.6 (Analysis of Complex Query Performance).
--
-- Test query: "Get all customer order payloads processed in the last 30 days
-- but only for customers with lifetime spend greater than $500.00 — returning
-- the aggregated order line items with the product names."
--
-- Results:
--   PostgreSQL 15 :  ~45 ms  (cost-based optimizer + compound B-tree indexes)
--   MongoDB 7.0   : ~280 ms  (multi-stage $lookup aggregation pipeline)
--   Cassandra 4.1 :   N/A    (structurally unrepresentable without full scan)
-- =============================================================================
 
-- ---------------------------------------------------------------------------
-- SECTION 1: PostgreSQL (SQL)
-- ---------------------------------------------------------------------------
 
-- Step 1A: Create benchmark schema
CREATE TABLE IF NOT EXISTS customers (
    customer_id    SERIAL       PRIMARY KEY,
    name           VARCHAR(255) NOT NULL,
    email          VARCHAR(255) UNIQUE NOT NULL,
    country        VARCHAR(100),
    created_at     TIMESTAMP    DEFAULT NOW(),
    lifetime_spend NUMERIC(12,2) DEFAULT 0
);
 
CREATE TABLE IF NOT EXISTS orders (
    order_id     SERIAL       PRIMARY KEY,
    customer_id  INT          NOT NULL REFERENCES customers(customer_id),
    order_date   TIMESTAMP    NOT NULL DEFAULT NOW(),
    status       VARCHAR(50)  NOT NULL DEFAULT 'pending',
    total_amount NUMERIC(12,2) NOT NULL
);
 
CREATE TABLE IF NOT EXISTS order_items (
    order_item_id SERIAL       PRIMARY KEY,
    order_id      INT          NOT NULL REFERENCES orders(order_id),
    product_id    INT          NOT NULL,
    quantity      INT          NOT NULL,
    unit_price    NUMERIC(10,2) NOT NULL
);
 
CREATE TABLE IF NOT EXISTS products (
    product_id   SERIAL        PRIMARY KEY,
    product_name VARCHAR(255)  NOT NULL,
    category     VARCHAR(100),
    price        NUMERIC(10,2) NOT NULL,
    stock_qty    INT           DEFAULT 0
);
 
-- Step 1B: Create indexes used in the benchmark (Chapter 4.6)
CREATE INDEX IF NOT EXISTS idx_orders_customer_date
    ON orders(customer_id, order_date DESC);
 
CREATE INDEX IF NOT EXISTS idx_orders_date
    ON orders(order_date DESC);
 
CREATE INDEX IF NOT EXISTS idx_customers_spend
    ON customers(lifetime_spend DESC);
 
CREATE INDEX IF NOT EXISTS idx_order_items_order
    ON order_items(order_id);
 
-- Step 1C: THE BENCHMARK QUERY — PostgreSQL
-- Measured execution time: ~45 ms on the thesis benchmark environment
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
SELECT
    c.customer_id,
    c.name            AS customer_name,
    c.email,
    o.order_id,
    o.order_date,
    o.total_amount    AS order_total,
    oi.order_item_id,
    oi.quantity,
    oi.unit_price,
    oi.quantity * oi.unit_price AS line_total,
    p.product_name,
    p.category
FROM customers c
JOIN orders o      ON o.customer_id  = c.customer_id
JOIN order_items oi ON oi.order_id   = o.order_id
JOIN products p     ON p.product_id  = oi.product_id
WHERE o.order_date       >= NOW() - INTERVAL '30 days'
  AND c.lifetime_spend   >  500.00
ORDER BY c.customer_id, o.order_date DESC, oi.order_item_id;
 
-- ---------------------------------------------------------------------------
-- SECTION 2: MongoDB Aggregation Pipeline (JavaScript)
-- ---------------------------------------------------------------------------
-- db.orders.aggregate([
--   // Stage 1: Filter orders in last 30 days
--   { $match: {
--       order_date: { $gte: new Date(Date.now() - 30 * 24 * 60 * 60 * 1000) }
--   }},
--
--   // Stage 2: Join customers — simulate relational FK join
--   { $lookup: {
--       from:         "customers",
--       localField:   "customer_id",
--       foreignField: "_id",
--       as:           "customer"
--   }},
--   { $unwind: "$customer" },
--
--   // Stage 3: Filter by customer lifetime_spend > 500
--   { $match: { "customer.lifetime_spend": { $gt: 500 } }},
--
--   // Stage 4: Unwind embedded items array
--   { $unwind: "$items" },
--
--   // Stage 5: Join products for product name
--   { $lookup: {
--       from:         "products",
--       localField:   "items.product_id",
--       foreignField: "_id",
--       as:           "product"
--   }},
--   { $unwind: "$product" },
--
--   // Stage 6: Project final shape
--   { $project: {
--       customer_id:    "$customer._id",
--       customer_name:  "$customer.name",
--       email:          "$customer.email",
--       order_id:       "$_id",
--       order_date:     1,
--       order_total:    "$total_amount",
--       product_name:   "$product.name",
--       category:       "$product.category",
--       quantity:       "$items.quantity",
--       unit_price:     "$items.unit_price",
--       line_total:     { $multiply: ["$items.quantity", "$items.unit_price"] }
--   }},
--   { $sort: { customer_id: 1, order_date: -1 } }
-- ])
-- NOTE: Execution time ~280 ms — 6.2× slower than PostgreSQL for this query pattern.
-- Multi-$lookup pipeline cannot be reordered by the optimizer; each lookup
-- performs a per-document sub-scan of the joined collection.
 
-- ---------------------------------------------------------------------------
-- SECTION 3: Apache Cassandra — Structural Impossibility
-- ---------------------------------------------------------------------------
-- The target query cannot be expressed in CQL without violating Cassandra's
-- core design constraint: queries must be bounded by a partition key.
--
-- Cassandra CQL equivalent WOULD require (pseudo-code):
--   1. SELECT * FROM orders WHERE order_date >= ? ALLOW FILTERING;
--      → Full table scan across all partitions — BLOCKED by driver for N > threshold
--   2. For each order: SELECT * FROM customers WHERE customer_id = ?
--      → N+1 round-trips to coordinator nodes
--   3. For each valid customer: SELECT * FROM order_items WHERE order_id = ?
--      → M additional round-trips
--   4. Filter, join and sort in application memory.
--
-- This application-side join approach generates:
--   - O(rows) network round-trips to Cassandra nodes
--   - Full result sets loaded into application heap
--   - No server-side filtering or projection pushdown
-- The overhead balloons total execution time to multiple seconds for the
-- dataset sizes tested, confirming that Cassandra is architecturally unsuited
-- to ad-hoc multi-entity analytical queries. (Thesis Chapter 4.6)
 
-- ---------------------------------------------------------------------------
-- SECTION 4: Synthetic Data Generator (PostgreSQL)
-- ---------------------------------------------------------------------------
-- Populates the e-commerce schema with realistic cardinality ratios
-- matching the thesis benchmark dataset.
 
INSERT INTO customers (name, email, country, lifetime_spend)
SELECT
    'Customer_' || gs,
    'user_' || gs || '@example.com',
    (ARRAY['US','DE','GB','FR','JP','BR','CA','AU','IN','MX'])[1 + (gs % 10)],
    round((random() * 2000)::numeric, 2)
FROM generate_series(1, 100000) AS gs
ON CONFLICT DO NOTHING;
 
INSERT INTO products (product_name, category, price, stock_qty)
SELECT
    'Product_' || gs,
    (ARRAY['Electronics','Clothing','Books','Home','Sports','Food','Toys'])[1 + (gs % 7)],
    round((5 + random() * 995)::numeric, 2),
    (random() * 1000)::int
FROM generate_series(1, 10000) AS gs
ON CONFLICT DO NOTHING;
 
-- Orders: ~10 orders per customer average, spanning 90 days
INSERT INTO orders (customer_id, order_date, status, total_amount)
SELECT
    1 + (random() * 99999)::int,
    NOW() - (random() * interval '90 days'),
    (ARRAY['pending','processing','shipped','delivered','cancelled'])[1 + (random()*4)::int],
    round((10 + random() * 490)::numeric, 2)
FROM generate_series(1, 1000000) AS gs;
 
-- Order items: ~3 items per order average
INSERT INTO order_items (order_id, product_id, quantity, unit_price)
SELECT
    o.order_id,
    1 + (random() * 9999)::int,
    1 + (random() * 9)::int,
    round((5 + random() * 295)::numeric, 2)
FROM orders o, generate_series(1, 3) AS gs;
 
-- Update lifetime_spend for customers
UPDATE customers c
SET lifetime_spend = sub.total
FROM (
    SELECT customer_id, SUM(total_amount) AS total
    FROM orders
    GROUP BY customer_id
) sub
WHERE c.customer_id = sub.customer_id;
