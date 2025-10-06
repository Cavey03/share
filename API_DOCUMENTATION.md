# ClearVue API Documentation

## Quick Start for Dashboard Development

**System Status**: All analytics endpoints are live and tested ✅  
**Base URL**: `http://localhost:3000`  
**Health Check**: `GET /health` - Returns `{"ok":true,"mongo":true,"kafka":true}`

### Essential Endpoints for Dashboard:
- `GET /metrics/dashboard` - Complete dashboard summary
- `GET /metrics/sales/period` - Sales trends over time
- `GET /metrics/sales/region` - Regional performance
- `GET /metrics/sales/top-customers` - Top performing customers
- `GET /metrics/sales/product-category` - Product category analytics

## Analytics Endpoints (`/metrics`)

The API includes comprehensive analytics endpoints for BI dashboard integration.

### Available Endpoints

#### 1. Sales Metrics by Period
```
GET /metrics/sales/period?startPeriod=201901&endPeriod=201912
```
Returns sales data aggregated by financial period with:
- Total sales amount
- Total quantity sold
- Transaction count
- Average transaction value

#### 2. Sales by Region
```
GET /metrics/sales/region?startPeriod=201901&endPeriod=201912
```
Returns sales performance by customer region with:
- Total sales per region
- Customer count per region
- Transaction count per region

#### 3. Sales by Product Category
```
GET /metrics/sales/product-category?startPeriod=201901&endPeriod=201912&limit=20
```
Returns top-selling product categories with:
- Total sales per category
- Product count per category
- Average selling price

#### 4. Top Customers
```
GET /metrics/sales/top-customers?startPeriod=201901&endPeriod=201912&limit=10
```
Returns top customers by sales volume with:
- Total sales amount
- Transaction count
- Average transaction value
- Credit limit information

#### 5. Payment Analytics
```
GET /metrics/payments?startPeriod=201901&endPeriod=201912
```
Returns payment analytics by period with:
- Total payments
- Total discounts
- Payment count
- Net payments (payments minus discounts)

#### 6. Dashboard Summary
```
GET /metrics/dashboard?period=201901
```
Returns comprehensive dashboard metrics including:
- Sales summary (total sales, quantity, transactions)
- Payment summary (total payments, discounts, net payments)
- Customer count
- Product count

## Data Access Endpoints

### Basic Data Access
```
GET /customers?limit=50
GET /customer?limit=50        # Alias for consistency
GET /products?limit=50
```

### Real-time Data Streaming
```
POST /payments
```
Publishes payment transactions to Kafka for real-time processing.
**Example payload:**
```json
{
  "deposit_ref": "UI-001",
  "amount": 123.45,
  "customer": "599000",
  "ts": "2025-10-03"
}
```

## Database Indexes

The following indexes have been created for optimal query performance:

### Sales Headers Collection
- `FIN_PERIOD` (single field)
- `CUSTOMER_NUMBER + FIN_PERIOD` (compound)
- `REP_CODE + FIN_PERIOD` (compound)
- `TRANS_DATE` (single field)
- `DOC_NUMBER` (single field) - speeds up lookups into sales_line

### Sales Lines Collection
- `INVENTORY_CODE` (single field)
- `DOC_NUMBER` (single field)
- `DOC_NUMBER + INVENTORY_CODE` (compound) - helps category/product analytics

### Payment Lines Collection
- `FIN_PERIOD` (single field)
- `CUSTOMER_NUMBER + FIN_PERIOD` (compound)
- `DEPOSIT_DATE` (single field)

### Customer Collection
- `REGION_CODE` (single field)
- `CCAT_CODE` (single field)

## System Metrics Endpoints

#### 1. Prometheus Metrics
```
GET /metrics
```
Returns Prometheus-formatted metrics for system monitoring.

#### 2. System Status JSON
```
GET /metrics.json
```
Returns JSON with collection document counts and system status:
- Collection document counts
- Kafka connection status
- MongoDB connection status
- Timestamp

## Usage Examples

### Get sales data for Q1 2019
```bash
curl "http://localhost:3000/metrics/sales/period?startPeriod=201901&endPeriod=201903"
```

### Get top 5 customers for 2019
```bash
curl "http://localhost:3000/metrics/sales/top-customers?startPeriod=201901&endPeriod=201912&limit=5"
```
**Note**: This endpoint requires date range parameters for optimal performance.

### Get dashboard summary for specific period
```bash
curl "http://localhost:3000/metrics/dashboard?period=201901"
```

### Get system metrics
```bash
curl "http://localhost:3000/metrics.json"
```

## Performance Benefits

The implemented indexes provide significant performance improvements for:
- Period-based queries (financial year analysis)
- Customer segmentation analytics
- Product category analysis
- Regional performance tracking
- Payment analytics

These optimizations ensure fast response times for dashboard visualizations and real-time analytics.

## Data Resilience Improvements

### Numeric Casting
All analytics endpoints now include robust numeric casting to handle mixed data types:
- `FIN_PERIOD` is normalized to integer using `$toInt`
- Financial fields (`TOTAL_LINE_PRICE`, `TOT_PAYMENT`, `DISCOUNT`) are cast to double using `$toDouble`
- Quantity fields are cast to integer using `$toInt`
- Null values are handled with `$ifNull` defaults

### Performance Optimizations
- All aggregation pipelines use `{ allowDiskUse: true }` for large datasets
- Numeric calculations use mathematical operations instead of string manipulation
- Year/month extraction uses `$floor` and `$mod` operations for reliability

### Index Strategy
- **Sales Headers**: `FIN_PERIOD`, `DOC_NUMBER`, compound indexes for customer/rep + period
- **Sales Lines**: `INVENTORY_CODE`, `DOC_NUMBER`, compound index for document + inventory
- **Payment Lines**: `FIN_PERIOD`, compound indexes for customer + period
- **Customers**: `REGION_CODE`, `CCAT_CODE`

## Configuration

### Kafka Broker
- Default broker changed to `kafka:9092` (matches docker-compose configuration)
- Maintains `.env` override support for flexibility

### Route Consistency
- Both `/customer` and `/customers` endpoints available
- Enhanced parameter validation with bounds checking

## Troubleshooting

### Common Issues

**"Cannot GET /metrics/*" Error**
- **Cause**: API container running old code
- **Solution**: Rebuild the API container
  ```bash
  docker compose up -d --build api
  ```

**Empty Results from Analytics Endpoints**
- **Cause**: No data in specified date range
- **Solution**: Check available date ranges with:
  ```bash
  curl "http://localhost:3000/metrics.json"
  ```
  Use periods like `201901` through `201912` for 2019 data.

**Slow Query Performance**
- **Cause**: Large datasets without proper indexing
- **Solution**: Indexes are automatically created on startup. Verify with health check.

### System Verification
```bash
# Check all services are running
docker ps

# Verify API health
curl http://localhost:3000/health

# Check data availability
curl "http://localhost:3000/metrics.json"
```
