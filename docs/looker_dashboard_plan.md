# Looker Studio Dashboard Plan

## Connection Setup

1. Open Looker Studio (lookerstudio.google.com)
2. Create a new data source → BigQuery
3. Connect to: `your-gcp-project-id` → `curated_marts`
4. Create one data source per mart table (or use a blended source)
5. Build reports and share

## Dashboard Pages

---

### Page 1: Executive Overview

**Source:** `mart_daily_revenue`

| Chart | Type | Dimensions | Metrics |
|-------|------|------------|---------|
| Daily Revenue Trend | Time series | date | revenue, rolling_7d_revenue |
| Total Revenue (MTD) | Scorecard | — | SUM(revenue) |
| Total Orders | Scorecard | — | SUM(transaction_count) |
| Average Order Value | Scorecard | — | AVG(avg_transaction_value) |
| Revenue by Month | Bar chart | year_month | SUM(revenue) |
| Weekday vs Weekend | Pie chart | is_weekday | SUM(revenue) |
| Holiday Season Impact | Comparison | is_holiday_season | AVG(revenue) |

**Filters:** Date range picker (default: last 30 days)

---

### Page 2: Product Performance

**Source:** `mart_top_products`

| Chart | Type | Dimensions | Metrics |
|-------|------|------------|---------|
| Top 10 Products by Revenue | Bar chart | product_name | total_revenue |
| Revenue by Category | Treemap | category | total_revenue |
| Category Share | Pie chart | category | revenue_share_pct |
| Product Rating vs Revenue | Scatter plot | rating_band | total_revenue, total_units_sold |
| Price Tier Breakdown | Stacked bar | price_tier | total_revenue, transaction_count |
| Top Brands | Table | brand | total_revenue, avg_transaction_value |

**Filters:** Category, brand, price_tier

---

### Page 3: Customer Analytics

**Primary source:** `mart_customer_lifetime_value`
**Secondary source:** `mart_customer_retention`

| Chart | Type | Dimensions | Metrics |
|-------|------|------------|---------|
| CLV Distribution | Histogram | customer_segment | COUNT |
| Customer Segments | Donut | customer_segment | COUNT, SUM(total_revenue) |
| Churn Risk | Bar chart | churn_risk | COUNT |
| Top 20 Customers | Table | customer_name, tier | total_revenue, order_count |
| Cohort Retention Heatmap | Pivot table | cohort, months_since | retention_rate_pct |
| Repeat Purchase Rate | Scorecard | — | repeat_purchase_rate_pct |
| CLV by Country | Geo chart | country | AVG(total_revenue) |

**Filters:** Country, tier, customer_segment, churn_risk

---

### Page 4: Operations

**Sources:** `mart_inventory_risk`, `mart_payment_success_rate`, `fact_shipments`

| Chart | Type | Dimensions | Metrics |
|-------|------|------------|---------|
| Inventory Risk Summary | Scorecard | risk_level | COUNT (CRITICAL+HIGH) |
| Out-of-Stock Products | Table | product_name | current_stock, days_of_stock_remaining |
| Payment Success Rate | Line chart | date | success_rate_pct |
| Failed Payments by Method | Bar chart | payment_method | failed_payments |
| Shipment Delay Rate | Line chart | carrier | late_rate_pct |
| Avg Transit Time | Bar chart | carrier | avg_transit_days |
| Inventory Value at Risk | Treemap | category | inventory_value (risk=CRITICAL) |

**Filters:** Date range, carrier, risk_level, payment_method

---

## Sharing & Governance

- Set data source to "Viewer can see data" for public portfolios
- Use scheduled email delivery for daily executive reports
- Apply row-level security for multi-tenant production deployments
- Cache refresh: set to 12h for dashboard-level caching

## Looker Studio Tips

- Use **calculated fields** for derived metrics (e.g. `gross_margin_pct = (unit_price - cost_price) / unit_price * 100`)
- Use **blended data sources** to join `mart_daily_revenue` with `mart_conversion_funnel` on `year_month`
- Set **default date range** to "Last 30 days" on all pages
- Use **report-level filters** so all pages update together when the date range changes
