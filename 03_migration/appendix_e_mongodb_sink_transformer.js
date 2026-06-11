/**
 * APPENDIX E — MongoDB Sink Transformer (Node.js)
 * Thesis: Relational and Non-Relational Databases — Migration Tools (Ch. 3)
 *
 * Consumes Debezium CDC events from Kafka topics (one per table),
 * applies the schema mapping (relational → document embedding strategy),
 * and upserts / deletes the corresponding MongoDB documents.
 *
 * Schema transformation rules (Chapter 3.4.1 — Embedding vs. Referencing):
 *   - customers      → top-level document  { _id, name, email, lifetime_spend }
 *   - orders         → embedded inside customer OR separate collection
 *   - order_items    → embedded array inside each order document
 *   - products       → separate collection (referenced by _id from order_items)
 *   - reviews        → embedded array inside each product document
 *
 * Run: node appendix_E_mongo_sink_transformer.js \
 *        --bootstrap localhost:9092 \
 *        --topic-prefix cdc.ecommerce \
 *        --mongo-uri "mongodb://localhost:27017/?replicaSet=rs0" \
 *        --mongo-db ecommerce_new
 */
 
'use strict';
 
const { Kafka }      = require('kafkajs');
const { MongoClient} = require('mongodb');
const fs             = require('fs');
 
// ---------------------------------------------------------------------------
// CLI args
// ---------------------------------------------------------------------------
const args = Object.fromEntries(
  process.argv.slice(2)
    .reduce((acc, v, i, arr) => {
      if (v.startsWith('--')) acc.push([v.slice(2), arr[i + 1]]);
      return acc;
    }, [])
);
 
const BOOTSTRAP    = args['bootstrap']     || 'localhost:9092';
const TOPIC_PREFIX = args['topic-prefix']  || 'cdc.ecommerce';
const MONGO_URI    = args['mongo-uri']     || 'mongodb://localhost:27017/';
const MONGO_DB     = args['mongo-db']      || 'ecommerce_new';
const SCHEMA_MAP   = args['schema-map']    ? JSON.parse(fs.readFileSync(args['schema-map'])) : null;
 
const TABLES = ['customers', 'orders', 'order_items', 'products', 'reviews'];
 
// ---------------------------------------------------------------------------
// Metric counters
// ---------------------------------------------------------------------------
const metrics = {};
TABLES.forEach(t => { metrics[t] = { inserts: 0, updates: 0, deletes: 0, errors: 0 }; });
 
let lastMetricLog = Date.now();
function logMetrics() {
  if (Date.now() - lastMetricLog < 10000) return;
  lastMetricLog = Date.now();
  console.log('[Metrics]', JSON.stringify(metrics));
}
 
// ---------------------------------------------------------------------------
// Schema transformation helpers
// ---------------------------------------------------------------------------
 
/**
 * Convert a Debezium 'after' payload (flat relational row) to a MongoDB document.
 * Applies embedding strategy from Chapter 3.4.1.
 */
function transformRow(table, row) {
  if (!row) return null;
 
  switch (table) {
    case 'customers':
      return {
        _id:            row.customer_id,
        name:           row.name,
        email:          row.email,
        country:        row.country,
        created_at:     new Date(row.created_at),
        lifetime_spend: parseFloat(row.lifetime_spend ?? 0),
      };
 
    case 'orders':
      return {
        _id:          row.order_id,
        customer_id:  row.customer_id,   // reference → used for embedding during denorm pass
        order_date:   new Date(row.order_date),
        status:       row.status,
        total_amount: parseFloat(row.total_amount ?? 0),
        items:        [],                // order_items embedded by a subsequent message
      };
 
    case 'order_items':
      return {
        order_item_id: row.order_item_id,
        order_id:      row.order_id,
        product_id:    row.product_id,
        quantity:      parseInt(row.quantity, 10),
        unit_price:    parseFloat(row.unit_price),
        line_total:    parseFloat(row.quantity) * parseFloat(row.unit_price),
      };
 
    case 'products':
      return {
        _id:          row.product_id,
        name:         row.product_name,
        category:     row.category,
        price:        parseFloat(row.price),
        stock_qty:    parseInt(row.stock_qty, 10),
        reviews:      [],
      };
 
    case 'reviews':
      return {
        review_id:  row.review_id,
        product_id: row.product_id,
        customer_id:row.customer_id,
        rating:     parseInt(row.rating, 10),
        body:       row.review_body,
        created_at: new Date(row.created_at),
      };
 
    default:
      return row;
  }
}
 
/**
 * Get the MongoDB primary key field for a given table.
 */
function getPK(table) {
  const pkMap = {
    customers:   '_id',
    orders:      '_id',
    order_items: 'order_item_id',
    products:    '_id',
    reviews:     'review_id',
  };
  return pkMap[table] || '_id';
}
 
// ---------------------------------------------------------------------------
// Apply CDC operation to MongoDB
// ---------------------------------------------------------------------------
async function applyEvent(db, table, op, before, after) {
  const col = db.collection(table);
  const pk  = getPK(table);
  const doc = transformRow(table, after);
 
  try {
    if (op === 'c' || op === 'r') {
      // INSERT or read (snapshot)
      if (!doc) return;
      await col.replaceOne({ [pk]: doc[pk] }, doc, { upsert: true });
      metrics[table].inserts++;
 
      // For order_items: also push item into parent order document
      if (table === 'order_items' && doc.order_id != null) {
        await db.collection('orders').updateOne(
          { _id: doc.order_id },
          { $addToSet: { items: doc } }
        );
      }
      // For reviews: also push into parent product document
      if (table === 'reviews' && doc.product_id != null) {
        await db.collection('products').updateOne(
          { _id: doc.product_id },
          { $addToSet: { reviews: doc } }
        );
      }
 
    } else if (op === 'u') {
      // UPDATE
      if (!doc) return;
      await col.replaceOne({ [pk]: doc[pk] }, doc, { upsert: true });
      metrics[table].updates++;
 
    } else if (op === 'd') {
      // DELETE
      const beforeDoc = transformRow(table, before);
      if (!beforeDoc) return;
      await col.deleteOne({ [pk]: beforeDoc[pk] });
      metrics[table].deletes++;
    }
  } catch (err) {
    metrics[table].errors++;
    console.error(`[Error] table=${table} op=${op} error=${err.message}`);
  }
}
 
// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------
async function main() {
  console.log(`[Init] Connecting to MongoDB: ${MONGO_URI}`);
  const mongoClient = new MongoClient(MONGO_URI, { maxPoolSize: 20 });
  await mongoClient.connect();
  const db = mongoClient.db(MONGO_DB);
 
  console.log(`[Init] Connecting to Kafka: ${BOOTSTRAP}`);
  const kafka    = new Kafka({ clientId: 'mongo-sink', brokers: [BOOTSTRAP] });
  const consumer = kafka.consumer({ groupId: 'mongo-sink-transformer' });
 
  const topics = TABLES.map(t => ({ topic: `${TOPIC_PREFIX}.public.${t}` }));
  await consumer.connect();
  await consumer.subscribe({ topics: topics.map(t => t.topic), fromBeginning: false });
 
  console.log('[Init] Subscribed to topics:', topics.map(t => t.topic).join(', '));
  console.log('[Init] Starting event processing loop...');
 
  await consumer.run({
    eachBatch: async ({ batch }) => {
      for (const message of batch.messages) {
        if (!message.value) continue;
 
        let envelope;
        try { envelope = JSON.parse(message.value.toString()); }
        catch { continue; }
 
        const payload = envelope.payload ?? envelope;
        const op      = payload.op;          // 'c', 'u', 'd', 'r'
        const before  = payload.before;
        const after   = payload.after;
 
        // Derive table name from topic: cdc.ecommerce.public.customers → customers
        const topicParts = batch.topic.split('.');
        const table = topicParts[topicParts.length - 1];
 
        if (!TABLES.includes(table)) continue;
        if (!['c', 'u', 'd', 'r'].includes(op)) continue;
 
        await applyEvent(db, table, op, before, after);
        logMetrics();
      }
    },
  });
}
 
main().catch(err => {
  console.error('[Fatal]', err);
  process.exit(1);
});
