import express from "express";
import mongoose from "mongoose";
import { Kafka } from "kafkajs";

const PORT = process.env.PORT || 3000;
const MONGO_URI =
  process.env.MONGO_URI ||
  "mongodb://admin:adminpass@mongo:27017/clearvue?authSource=admin";

// For apache/kafka example, internal DOCKER listener is usually 9093
const KAFKA_BROKERS = (process.env.KAFKA_BROKERS || "kafka:9093").split(",");

const app = express();
app.use(express.json());

// --- Mongo models (schemaless) ---
const Customers = mongoose.model("Customers", new mongoose.Schema({}, { strict: false }), "customers");
const Products  = mongoose.model("Products",  new mongoose.Schema({}, { strict: false }), "products");

// --- Kafka (connect in background so server still starts) ---
let producer = null;
let kafkaReady = false;
async function initKafka() {
  try {
    const kafka = new Kafka({ brokers: KAFKA_BROKERS });
    producer = kafka.producer();
    await producer.connect();
    kafkaReady = true;
    console.log("Kafka connected");
  } catch (err) {
    console.error("Kafka connect failed:", err.message);
  }
}

// --- Routes ---
app.get("/health", (_req, res) => {
  const dbok = mongoose.connection.readyState === 1;
  res.json({ ok: true, mongo: dbok, kafka: kafkaReady });
});

app.get("/customers", async (req, res) => {
  const limit = Math.min(parseInt(req.query.limit || "50", 10), 500);
  const docs = await Customers.find({}).limit(limit).lean();
  res.json(docs);
});

app.get("/products", async (req, res) => {
  const limit = Math.min(parseInt(req.query.limit || "50", 10), 500);
  const docs = await Products.find({}).limit(limit).lean();
  res.json(docs);
});

app.post("/payments", async (req, res) => {
  try {
    if (!producer) throw new Error("Kafka not ready");
    await producer.send({
      topic: "payments",
      messages: [{ value: JSON.stringify(req.body) }]
    });
    res.status(202).json({ published: true });
  } catch (err) {
    res.status(503).json({ published: false, error: err.message });
  }
});

async function start() {
  await mongoose.connect(MONGO_URI, { autoIndex: false });
  app.listen(PORT, () => console.log(`API listening on :${PORT}`));
  initKafka(); // don't await; keep server booting even if Kafka is down
}

start().catch((err) => {
  console.error("Startup failed:", err);
  process.exit(1);
});
