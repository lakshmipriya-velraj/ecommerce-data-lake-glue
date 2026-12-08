-- Athena table definitions for the curated zone.
-- Replace YOUR-BUCKET with your S3 bucket name. Run each statement separately.

CREATE DATABASE IF NOT EXISTS olist_lake;

CREATE EXTERNAL TABLE olist_lake.fact_orders (
  customer_id string,
  order_id string,
  order_status string,
  order_purchase_timestamp timestamp,
  order_approved_at timestamp,
  order_delivered_carrier_date timestamp,
  order_delivered_customer_date timestamp,
  order_estimated_delivery_date timestamp,
  customer_unique_id string,
  customer_city string,
  customer_state string,
  items_count bigint,
  items_revenue double,
  freight_total double,
  payment_total double,
  payment_count bigint,
  max_installments int,
  primary_payment_type string,
  review_score int,
  delivery_days int,
  is_late boolean
)
PARTITIONED BY (order_year int, order_month int)
STORED AS PARQUET
LOCATION 's3://YOUR-BUCKET/curated/fact_orders/';

CREATE EXTERNAL TABLE olist_lake.fact_order_items (
  order_id string,
  order_item_id int,
  product_id string,
  seller_id string,
  shipping_limit_date timestamp,
  price double,
  freight_value double,
  customer_id string,
  order_status string,
  order_purchase_timestamp timestamp,
  customer_unique_id string,
  customer_city string,
  customer_state string,
  product_category_name_english string,
  seller_zip_code_prefix int,
  seller_city string,
  seller_state string,
  item_total double
)
PARTITIONED BY (order_year int, order_month int)
STORED AS PARQUET
LOCATION 's3://YOUR-BUCKET/curated/fact_order_items/';

-- Register the partition folders written by the Glue job.
MSCK REPAIR TABLE olist_lake.fact_orders;
MSCK REPAIR TABLE olist_lake.fact_order_items;
