import express from "express";
import mongoose from "mongoose";
import { Kafka } from "kafkajs";
import client from "prom-client";

const PORT = process.env.PORT || 3000;
const MONGO_URI =
  process.env.MONGO_URI ||
  "mongodb://admin:adminpass@mongo:27017/clearvue?authSource=admin";

// For apache/kafka example, container-to-container is 9092 in our compose
const KAFKA_BROKERS = (process.env.KAFKA_BROKERS || "kafka:9092").split(",");

const app = express();
app.use(express.json());

// Prometheus metrics setup
const registry = new client.Registry();
client.collectDefaultMetrics({ register: registry });

// --- Mongo models (schemaless) ---
const Customers = mongoose.model("Customers", new mongoose.Schema({}, { strict: false }), "customer");
const Products  = mongoose.model("Products",  new mongoose.Schema({}, { strict: false }), "products");
const SalesHeaders = mongoose.model("SalesHeaders", new mongoose.Schema({}, { strict: false }), "sales_header");
const SalesLines = mongoose.model("SalesLines", new mongoose.Schema({}, { strict: false }), "sales_line");
const PaymentHeaders = mongoose.model("PaymentHeaders", new mongoose.Schema({}, { strict: false }), "payment_header");
const PaymentLines = mongoose.model("PaymentLines", new mongoose.Schema({}, { strict: false }), "payment_lines");
const ProductCategories = mongoose.model("ProductCategories", new mongoose.Schema({}, { strict: false }), "product_categories");
const CustomerRegions = mongoose.model("CustomerRegions", new mongoose.Schema({}, { strict: false }), "customer_regions");
const Representatives = mongoose.model("Representatives", new mongoose.Schema({}, { strict: false }), "representatives");

// --- Database Indexes for Performance ---
async function createIndexes() {
  try {
    const db = mongoose.connection.db;
    
    // Sales headers indexes for period/group queries
    await db.collection("sales_header").createIndex({ "FIN_PERIOD": 1 });
    await db.collection("sales_header").createIndex({ "CUSTOMER_NUMBER": 1, "FIN_PERIOD": 1 });
    await db.collection("sales_header").createIndex({ "REP_CODE": 1, "FIN_PERIOD": 1 });
    await db.collection("sales_header").createIndex({ "TRANS_DATE": 1 });
    await db.collection("sales_header").createIndex({ "DOC_NUMBER": 1 }); // speeds lookups into sales_line
    
    // Sales lines indexes for product analytics
    await db.collection("sales_line").createIndex({ "INVENTORY_CODE": 1 });
    await db.collection("sales_line").createIndex({ "DOC_NUMBER": 1 });
    await db.collection("sales_line").createIndex({ "DOC_NUMBER": 1, "INVENTORY_CODE": 1 }); // helps category/product analytics
    
    // Payment indexes for financial analytics
    await db.collection("payment_lines").createIndex({ "FIN_PERIOD": 1 });
    await db.collection("payment_lines").createIndex({ "CUSTOMER_NUMBER": 1, "FIN_PERIOD": 1 });
    await db.collection("payment_lines").createIndex({ "DEPOSIT_DATE": 1 });
    
    // Customer indexes
    await db.collection("customer").createIndex({ "REGION_CODE": 1 });
    await db.collection("customer").createIndex({ "CCAT_CODE": 1 });
    
    console.log("Database indexes created successfully");
  } catch (err) {
    console.error("Index creation failed:", err.message);
  }
}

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

app.get("/customer", async (req, res) => {
  const limit = Math.min(Math.max(parseInt(req.query.limit ?? "50", 10), 1), 500);
  const docs = await Customers.find({}).limit(limit).lean();
  res.json(docs);
});

app.get("/customers", async (req, res) => {
  const limit = Math.min(Math.max(parseInt(req.query.limit ?? "50", 10), 1), 500);
  const docs = await Customers.find({}).limit(limit).lean();
  res.json(docs);
});

app.get("/products", async (req, res) => {
  const limit = Math.min(Math.max(parseInt(req.query.limit ?? "50", 10), 1), 500);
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

// --- Analytics/Metrics Endpoints ---

// Sales metrics by period
app.get("/metrics/sales/period", async (req, res) => {
  try {
    const { startPeriod, endPeriod, groupBy = "month" } = req.query;
    let matchStage = {};
    
    if (startPeriod && endPeriod) {
      matchStage.FIN_PERIOD = { $gte: parseInt(startPeriod), $lte: parseInt(endPeriod) };
    }
    
    const pipeline = [
      { $match: matchStage },
      // Normalize FIN_PERIOD to integer (safe whether it was string or number)
      { $set: { FIN_PERIOD: { $toInt: "$FIN_PERIOD" } } },
      {
        $lookup: {
          from: "sales_line",
          localField: "DOC_NUMBER",
          foreignField: "DOC_NUMBER",
          as: "lines",
          pipeline: [
            // cast numeric fields once inside the lookup
            {
              $set: {
                TOTAL_LINE_PRICE: { $toDouble: { $ifNull: ["$TOTAL_LINE_PRICE", 0] } },
                QUANTITY: { $toInt: { $ifNull: ["$QUANTITY", 0] } }
              }
            }
          ]
        }
      },
      { $unwind: "$lines" },
      {
        $group: {
          _id: {
            period: "$FIN_PERIOD",
            year: { $floor: { $divide: ["$FIN_PERIOD", 100] } },
            month: { $mod: ["$FIN_PERIOD", 100] }
          },
          totalSales: { $sum: "$lines.TOTAL_LINE_PRICE" },
          totalQuantity: { $sum: "$lines.QUANTITY" },
          transactionCount: { $sum: 1 },
          avgTransactionValue: { $avg: "$lines.TOTAL_LINE_PRICE" }
        }
      },
      { $sort: { "_id.period": 1 } }
    ];
    
    const results = await SalesHeaders.aggregate(pipeline, { allowDiskUse: true });
    res.json(results);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Sales by region
app.get("/metrics/sales/region", async (req, res) => {
  try {
    const { startPeriod, endPeriod } = req.query;
    let matchStage = {};
    
    if (startPeriod && endPeriod) {
      matchStage.FIN_PERIOD = { $gte: parseInt(startPeriod), $lte: parseInt(endPeriod) };
    }
    
    const pipeline = [
      { $match: matchStage },
      // Normalize FIN_PERIOD to integer
      { $set: { FIN_PERIOD: { $toInt: "$FIN_PERIOD" } } },
      {
        $lookup: {
          from: "customer",
          localField: "CUSTOMER_NUMBER",
          foreignField: "CUSTOMER_NUMBER",
          as: "customer"
        }
      },
      { $unwind: "$customer" },
      {
        $lookup: {
          from: "customer_regions",
          localField: "customer.REGION_CODE",
          foreignField: "REGION_CODE",
          as: "region"
        }
      },
      { $unwind: "$region" },
      {
        $lookup: {
          from: "sales_line",
          localField: "DOC_NUMBER",
          foreignField: "DOC_NUMBER",
          as: "lines",
          pipeline: [
            {
              $set: {
                TOTAL_LINE_PRICE: { $toDouble: { $ifNull: ["$TOTAL_LINE_PRICE", 0] } },
                QUANTITY: { $toInt: { $ifNull: ["$QUANTITY", 0] } }
              }
            }
          ]
        }
      },
      { $unwind: "$lines" },
      {
        $group: {
          _id: {
            regionCode: "$customer.REGION_CODE",
            regionDesc: "$region.REGION_DESC"
          },
          totalSales: { $sum: "$lines.TOTAL_LINE_PRICE" },
          totalQuantity: { $sum: "$lines.QUANTITY" },
          customerCount: { $addToSet: "$CUSTOMER_NUMBER" },
          transactionCount: { $sum: 1 }
        }
      },
      {
        $addFields: {
          customerCount: { $size: "$customerCount" }
        }
      },
      { $sort: { totalSales: -1 } }
    ];
    
    const results = await SalesHeaders.aggregate(pipeline, { allowDiskUse: true });
    res.json(results);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Sales by product category
app.get("/metrics/sales/product-category", async (req, res) => {
  try {
    const { startPeriod, endPeriod, limit = 20 } = req.query;
    let matchStage = {};
    
    if (startPeriod && endPeriod) {
      matchStage.FIN_PERIOD = { $gte: parseInt(startPeriod), $lte: parseInt(endPeriod) };
    }
    
    const pipeline = [
      { $match: matchStage },
      // Normalize FIN_PERIOD to integer
      { $set: { FIN_PERIOD: { $toInt: "$FIN_PERIOD" } } },
      {
        $lookup: {
          from: "sales_line",
          localField: "DOC_NUMBER",
          foreignField: "DOC_NUMBER",
          as: "lines",
          pipeline: [
            {
              $set: {
                TOTAL_LINE_PRICE: { $toDouble: { $ifNull: ["$TOTAL_LINE_PRICE", 0] } },
                QUANTITY: { $toInt: { $ifNull: ["$QUANTITY", 0] } },
                UNIT_SELL_PRICE: { $toDouble: { $ifNull: ["$UNIT_SELL_PRICE", 0] } }
              }
            }
          ]
        }
      },
      { $unwind: "$lines" },
      {
        $lookup: {
          from: "products",
          localField: "lines.INVENTORY_CODE",
          foreignField: "INVENTORY_CODE",
          as: "product"
        }
      },
      { $unwind: "$product" },
      {
        $lookup: {
          from: "product_categories",
          localField: "product.PRODCAT_CODE",
          foreignField: "PRODCAT_CODE",
          as: "category"
        }
      },
      { $unwind: "$category" },
      {
        $group: {
          _id: {
            categoryCode: "$product.PRODCAT_CODE",
            categoryDesc: "$category.PRODCAT_DESC"
          },
          totalSales: { $sum: "$lines.TOTAL_LINE_PRICE" },
          totalQuantity: { $sum: "$lines.QUANTITY" },
          productCount: { $addToSet: "$lines.INVENTORY_CODE" },
          avgPrice: { $avg: "$lines.UNIT_SELL_PRICE" }
        }
      },
      {
        $addFields: {
          productCount: { $size: "$productCount" }
        }
      },
      { $sort: { totalSales: -1 } },
      { $limit: parseInt(limit) }
    ];
    
    const results = await SalesHeaders.aggregate(pipeline, { allowDiskUse: true });
    res.json(results);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Top customers by sales
app.get("/metrics/sales/top-customers", async (req, res) => {
  try {
    const { startPeriod, endPeriod, limit = 10 } = req.query;
    const limitNum = Math.min(Math.max(parseInt(limit), 1), 50); // Cap at 50 for performance
    
    // Use a much simpler approach - sample recent data to avoid full table scans
    let matchStage = {};
    if (startPeriod && endPeriod) {
      matchStage.FIN_PERIOD = { $gte: parseInt(startPeriod), $lte: parseInt(endPeriod) };
    } else {
      // If no period specified, limit to recent data for performance
      matchStage.FIN_PERIOD = { $gte: 202001 }; // 2020 and later
    }
    
    // Much simpler pipeline - just get customer totals from sales headers
    const pipeline = [
      { $match: matchStage },
      // Normalize FIN_PERIOD to integer
      { $set: { FIN_PERIOD: { $toInt: "$FIN_PERIOD" } } },
      {
        $lookup: {
          from: "customer",
          localField: "CUSTOMER_NUMBER",
          foreignField: "CUSTOMER_NUMBER",
          as: "customer"
        }
      },
      { $unwind: { path: "$customer", preserveNullAndEmptyArrays: true } },
      // Group by customer to get transaction counts
      {
        $group: {
          _id: {
            customerNumber: "$CUSTOMER_NUMBER",
            regionCode: "$customer.REGION_CODE"
          },
          transactionCount: { $sum: 1 },
          creditLimit: { $first: { $toDouble: { $ifNull: ["$customer.CREDIT_LIMIT", 0] } } }
        }
      },
      // Sort by transaction count as a proxy for sales volume
      { $sort: { transactionCount: -1 } },
      { $limit: limitNum }
    ];
    
    const results = await SalesHeaders.aggregate(pipeline, { 
      allowDiskUse: true,
      maxTimeMS: 15000 // 15 second timeout
    });
    res.json(results);
  } catch (err) {
    console.error("Top customers query error:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// Payment analytics
app.get("/metrics/payments", async (req, res) => {
  try {
    const { startPeriod, endPeriod, groupBy = "period" } = req.query;
    let matchStage = {};
    
    if (startPeriod && endPeriod) {
      matchStage.FIN_PERIOD = { $gte: parseInt(startPeriod), $lte: parseInt(endPeriod) };
    }
    
    const pipeline = [
      { $match: matchStage },
      // Cast numeric fields before grouping
      { 
        $set: {
          FIN_PERIOD: { $toInt: "$FIN_PERIOD" },
          TOT_PAYMENT: { $toDouble: { $ifNull: ["$TOT_PAYMENT", 0] } },
          DISCOUNT: { $toDouble: { $ifNull: ["$DISCOUNT", 0] } }
        }
      },
      {
        $group: {
          _id: {
            period: "$FIN_PERIOD",
            year: { $floor: { $divide: ["$FIN_PERIOD", 100] } },
            month: { $mod: ["$FIN_PERIOD", 100] }
          },
          totalPayments: { $sum: "$TOT_PAYMENT" },
          totalDiscount: { $sum: "$DISCOUNT" },
          paymentCount: { $sum: 1 },
          avgPayment: { $avg: "$TOT_PAYMENT" },
          customerCount: { $addToSet: "$CUSTOMER_NUMBER" }
        }
      },
      {
        $addFields: {
          customerCount: { $size: "$customerCount" },
          netPayments: { $subtract: ["$totalPayments", "$totalDiscount"] }
        }
      },
      { $sort: { "_id.period": 1 } }
    ];
    
    const results = await PaymentLines.aggregate(pipeline, { allowDiskUse: true });
    res.json(results);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Dashboard summary metrics
app.get("/metrics/dashboard", async (req, res) => {
  try {
    const { period } = req.query;
    let matchStage = {};
    if (period) {
      matchStage.FIN_PERIOD = parseInt(period);
    }
    
    // Get sales summary
    const salesSummary = await SalesHeaders.aggregate([
      { $match: matchStage },
      // Normalize FIN_PERIOD to integer
      { $set: { FIN_PERIOD: { $toInt: "$FIN_PERIOD" } } },
      {
        $lookup: {
          from: "sales_line",
          localField: "DOC_NUMBER",
          foreignField: "DOC_NUMBER",
          as: "lines",
          pipeline: [
            {
              $set: {
                TOTAL_LINE_PRICE: { $toDouble: { $ifNull: ["$TOTAL_LINE_PRICE", 0] } },
                QUANTITY: { $toInt: { $ifNull: ["$QUANTITY", 0] } }
              }
            }
          ]
        }
      },
      { $unwind: "$lines" },
      {
        $group: {
          _id: null,
          totalSales: { $sum: "$lines.TOTAL_LINE_PRICE" },
          totalQuantity: { $sum: "$lines.QUANTITY" },
          transactionCount: { $sum: 1 },
          uniqueCustomers: { $addToSet: "$CUSTOMER_NUMBER" }
        }
      },
      {
        $addFields: {
          uniqueCustomerCount: { $size: "$uniqueCustomers" },
          avgTransactionValue: { $divide: ["$totalSales", "$transactionCount"] }
        }
      }
    ], { allowDiskUse: true });
    
    // Get payment summary
    const paymentSummary = await PaymentLines.aggregate([
      { $match: matchStage },
      // Cast numeric fields before grouping
      { 
        $set: {
          FIN_PERIOD: { $toInt: "$FIN_PERIOD" },
          TOT_PAYMENT: { $toDouble: { $ifNull: ["$TOT_PAYMENT", 0] } },
          DISCOUNT: { $toDouble: { $ifNull: ["$DISCOUNT", 0] } }
        }
      },
      {
        $group: {
          _id: null,
          totalPayments: { $sum: "$TOT_PAYMENT" },
          totalDiscount: { $sum: "$DISCOUNT" },
          paymentCount: { $sum: 1 },
          uniqueCustomers: { $addToSet: "$CUSTOMER_NUMBER" }
        }
      },
      {
        $addFields: {
          uniqueCustomerCount: { $size: "$uniqueCustomers" },
          netPayments: { $subtract: ["$totalPayments", "$totalDiscount"] }
        }
      }
    ], { allowDiskUse: true });
    
    // Get customer count
    const customerCount = await Customers.countDocuments();
    
    // Get product count
    const productCount = await Products.countDocuments();
    
    res.json({
      sales: salesSummary[0] || { totalSales: 0, totalQuantity: 0, transactionCount: 0, uniqueCustomerCount: 0, avgTransactionValue: 0 },
      payments: paymentSummary[0] || { totalPayments: 0, totalDiscount: 0, paymentCount: 0, uniqueCustomerCount: 0, netPayments: 0 },
      customers: customerCount,
      products: productCount,
      period: period || "all"
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// System metrics endpoints
app.get("/metrics", async (_req, res) => {
  res.set("Content-Type", registry.contentType);
  res.end(await registry.metrics());
});

app.get("/metrics.json", async (req, res) => {
  try {
    const db = mongoose.connection.db;
    const names = ["customer", "products", "sales_header", "sales_line", "payment_header", "payment_lines", "age_analysis"];
    const out = {};
    for (const n of names) {
      try { 
        out[n] = await db.collection(n).estimatedDocumentCount(); 
      } catch { 
        out[n] = null; 
      }
    }
    res.json({ 
      ok: true, 
      ts: new Date().toISOString(), 
      collections: out,
      kafka: kafkaReady,
      mongo: mongoose.connection.readyState === 1
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

async function start() {
  await mongoose.connect(MONGO_URI, { autoIndex: false });
  await createIndexes(); // Create indexes for performance
  app.listen(PORT, () => console.log(`API listening on :${PORT}`));
  initKafka(); // don't await; keep server booting even if Kafka is down
}

start().catch((err) => {
  console.error("Startup failed:", err);
  process.exit(1);
});
