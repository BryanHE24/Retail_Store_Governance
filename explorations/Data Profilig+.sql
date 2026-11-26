-- Databricks notebook source
-- DBTITLE 1,Untitled
-- MAGIC %python
-- MAGIC # Ingestion from the volume is handled by the pipeline (transformations/bronze.sql),
-- MAGIC # which loads online_retail.csv into this streaming table with Auto Loader.
-- MAGIC # Streaming tables are pipeline-owned and do not accept manual writeStream writes,
-- MAGIC # so this exploration cell only verifies the ingested result.
-- MAGIC bronze_table = "retail_governance.bronze.retail_raw"
-- MAGIC
-- MAGIC display(spark.table(bronze_table).groupBy("source_file").count())

-- COMMAND ----------

SELECT source_file, COUNT(*) AS row_count
FROM retail_governance.bronze.retail_raw
GROUP BY source_file;

-- COMMAND ----------

SELECT
    InvoiceNo, StockCode, Description, Quantity,
    InvoiceDate, UnitPrice, CustomerID, Country,
    COUNT(*) AS copies
FROM retail_governance.bronze.retail_raw
GROUP BY
    InvoiceNo, StockCode, Description, Quantity,
    InvoiceDate, UnitPrice, CustomerID, Country
HAVING COUNT(*) > 1
ORDER BY copies DESC
LIMIT 10;

-- COMMAND ----------

WITH repeated_lines AS (
    SELECT COUNT(*) AS copies
    FROM retail_governance.bronze.retail_raw
    GROUP BY
        InvoiceNo, StockCode, Description, Quantity,
        InvoiceDate, UnitPrice, CustomerID, Country
    HAVING COUNT(*) > 1
)
SELECT
    COUNT(*) AS groups_with_exact_matches,
    COALESCE(SUM(copies - 1), 0) AS rows_excluded_if_keeping_one
FROM repeated_lines;

-- COMMAND ----------

SELECT
    COUNT(*) AS total_rows,
    COUNT(CASE WHEN CustomerID IS NULL OR TRIM(CustomerID) = ''
               THEN 1 END) AS missing_customer_id,
    COUNT(CASE WHEN TRY_CAST(InvoiceDate AS TIMESTAMP) IS NULL
               THEN 1 END) AS unusable_invoice_date,
    COUNT(CASE WHEN TRY_CAST(UnitPrice AS DECIMAL(18, 4)) IS NULL
               THEN 1 END) AS unusable_unit_price
FROM retail_governance.bronze.retail_raw;

-- COMMAND ----------

WITH typed_lines AS (
    SELECT
        CASE WHEN UPPER(TRIM(InvoiceNo)) LIKE 'C%'
             THEN 'Cancellation' ELSE 'Other' END AS invoice_type,
        TRY_CAST(Quantity AS INT) AS quantity,
        TRY_CAST(UnitPrice AS DECIMAL(18, 4)) AS unit_price
    FROM retail_governance.bronze.retail_raw
)
SELECT
    invoice_type,
    COUNT(*) AS total_rows,
    COUNT(CASE WHEN quantity IS NULL THEN 1 END) AS unusable_quantity,
    COUNT(CASE WHEN quantity < 0 THEN 1 END) AS negative_quantity,
    COUNT(CASE WHEN quantity = 0 THEN 1 END) AS zero_quantity,
    COUNT(CASE WHEN unit_price < 0 THEN 1 END) AS negative_price,
    COUNT(CASE WHEN unit_price = 0 THEN 1 END) AS zero_price
FROM typed_lines
GROUP BY invoice_type;