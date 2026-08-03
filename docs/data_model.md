# Data Model

## Star Schema Overview

The analytics schema implements a **star schema** with five dimension tables and seven fact tables.

```
                       ┌─────────────┐
                       │  dim_date   │
                       └──────┬──────┘
                              │ date_id
            ┌─────────────────┼────────────────────┐
            │                 │                    │
    ┌───────┴──────┐  ┌───────┴──────────┐  ┌────┴──────────────┐
    │ dim_customer │  │ fact_transactions │  │   dim_product     │
    └──────┬───────┘  └───────┬──────────┘  └────┬──────────────┘
           │ customer_sk      │ product_sk        │
           │          ┌───────┴────────┐          │
           │          │  fact_orders   │          │
           │          └───────┬────────┘          │
           │                  │                   │
    ┌──────┴───────┐   ┌──────┴────────┐   ┌─────┴──────────────┐
    │ dim_location │   │fact_order_items│  │ dim_payment_method │
    └──────────────┘   └───────────────┘  └────────────────────┘
```

## Dimension Tables

### dim_customer
| Column | Type | Notes |
|--------|------|-------|
| customer_sk | INT64 | Surrogate key (FARM_FINGERPRINT hash) |
| customer_id | STRING | Natural key |
| customer_name | STRING | |
| email | STRING | |
| city, state, country | STRING | |
| signup_date | DATE | |
| tier | STRING | Bronze/Silver/Gold/Platinum |
| is_active | BOOL | |
| valid_from | TIMESTAMP | SCD Type 2 start |
| valid_to | TIMESTAMP | SCD Type 2 end (9999-12-31 = current) |
| is_current | BOOL | True for latest version |

**SCD Type 2:** Each time a customer's tier or address changes, a new row is inserted with a new `valid_from` and the previous row's `valid_to` is updated. Queries that need point-in-time history join on `customer_id` AND `transaction_date BETWEEN valid_from AND valid_to`.

### dim_product
| Column | Type | Notes |
|--------|------|-------|
| product_sk | INT64 | Surrogate key |
| product_id | STRING | Natural key |
| product_name, category, subcategory, brand, sku | STRING | |
| unit_price, cost_price | FLOAT64 | |
| gross_margin, margin_pct | FLOAT64 | Derived |
| rating_band | STRING | Top Rated / Well Rated / Average / Poorly Rated |
| price_tier | STRING | Premium / Mid-Range / Budget |

### dim_date
Pre-generated date spine from 2020 to 2030.
| Column | Notes |
|--------|-------|
| date_id | YYYYMMDD string for fast joins |
| year, quarter, month, day_of_month | Integers |
| month_name, day_name | Strings |
| is_weekday | Bool |
| is_holiday_season | Bool (Nov–Dec) |
| year_quarter, year_month | String labels |

### dim_location
Distinct city/state/country combinations from customer records.

### dim_payment_method
Payment methods with category grouping (Card / Digital Wallet / Bank / Crypto).

## Fact Tables

### fact_transactions
Grain: one row per transaction.
Key metrics: `amount`, `quantity`, `gross_revenue`, `status`.

### fact_orders
Grain: one row per order. Enriched with `item_count` and `total_units` from order_items.

### fact_order_items
Grain: one row per order line item. Includes `net_line_total` after discount.

### fact_payments
Grain: one row per payment attempt. Includes `is_successful` flag for easy aggregation.

### fact_shipments
Grain: one row per shipment. Includes `transit_days`, `delivery_delay_days`, `delivery_performance` (on_time / late / in_transit).

### fact_web_events
Grain: one row per web event. Includes `funnel_stage` (1=page_view → 5=purchase) for funnel analysis.

### fact_inventory_snapshot
Grain: one row per product × warehouse × snapshot_date.
Includes `days_of_stock_remaining` calculated from average daily sales velocity.
