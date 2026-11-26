-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### Inspect the csv file

-- COMMAND ----------

SELECT
    *,
    _metadata.file_name AS source_file
FROM read_files(
    :source_path,
    format => 'csv',
    header => true,
    inferColumnTypes => false
)
LIMIT 5;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Silver validation

-- COMMAND ----------

SELECT 'Bronze' AS dataset, COUNT(*) AS row_count
FROM retail_governance.bronze.retail_raw

UNION ALL

SELECT 'Silver clean', COUNT(*)
FROM retail_governance.silver.retail_clean

UNION ALL

SELECT 'Silver quarantine', COUNT(*)
FROM retail_governance.silver.retail_quarantine;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Validate gold

-- COMMAND ----------

SELECT 'Silver' AS layer, SUM(line_amount_gbp) AS net_sales_gbp
FROM retail_governance.silver.retail_clean

UNION ALL

SELECT 'Gold', SUM(net_sales_gbp)
FROM retail_governance.gold.daily_sales_by_country;

-- COMMAND ----------

CREATE OR REPLACE FUNCTION retail_governance.silver.retail_country_filter(
    row_country STRING
)
RETURNS BOOLEAN
RETURN session_user() = 'manager@example.com'
    OR row_country = 'United Kingdom';

CREATE OR REPLACE FUNCTION retail_governance.silver.retail_customer_mask(
    customer_id STRING
)
RETURNS STRING
RETURN CASE
    WHEN session_user() = 'manager@example.com' THEN customer_id
    ELSE NULL
END;

-- COMMAND ----------

SELECT session_user();

-- COMMAND ----------

DESCRIBE TABLE EXTENDED retail_governance.silver.retail_clean;

SELECT SUM(net_sales_gbp) AS total_net_sales_gbp
FROM retail_governance.gold.daily_sales_by_country;DESCRIBE TABLE EXTENDED retail_governance.silver.retail_clean;

SELECT SUM(net_sales_gbp) AS total_net_sales_gbp
FROM retail_governance.gold.daily_sales_by_country;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Export Gold from Databricks
-- MAGIC

-- COMMAND ----------

SELECT
    sales_date,
    Country,
    gross_sales_gbp,
    cancellation_value_gbp,
    net_sales_gbp
FROM retail_governance.gold.daily_sales_by_country
ORDER BY sales_date, Country;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Compare data against POWERBI

-- COMMAND ----------

SELECT
    SUM(gross_sales_gbp) AS gross_sales_gbp,
    SUM(cancellation_value_gbp) AS cancellation_value_gbp,
    SUM(net_sales_gbp) AS net_sales_gbp
FROM retail_governance.gold.daily_sales_by_country
WHERE Country = 'United Kingdom'
  AND sales_date BETWEEN DATE '2010-12-01' AND DATE '2011-03-03';