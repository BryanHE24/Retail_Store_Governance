# Databricks notebook source
# MAGIC %md
# MAGIC ## Grant access to an employee (I'm a manager here giving access)

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE CATALOG ON CATALOG retail_governance TO `employee@example.com`;
# MAGIC GRANT USE SCHEMA ON SCHEMA retail_governance.silver TO `employee@example.com`;
# MAGIC GRANT USE SCHEMA ON SCHEMA retail_governance.gold TO `employee@example.com`;
# MAGIC
# MAGIC GRANT SELECT ON TABLE retail_governance.silver.retail_clean TO `employee@example.com`;
# MAGIC GRANT SELECT ON TABLE retail_governance.gold.daily_sales_by_country TO `employee@example.com`;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test both logins

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS visible_rows,
# MAGIC     COUNT(DISTINCT Country) AS visible_countries,
# MAGIC     COUNT_IF(Country <> 'United Kingdom') AS non_uk_rows,
# MAGIC     COUNT(CustomerID) AS visible_customer_ids
# MAGIC FROM retail_governance.silver.retail_clean;
# MAGIC
# MAGIC SELECT SUM(net_sales_gbp) AS total_net_sales_gbp
# MAGIC FROM retail_governance.gold.daily_sales_by_country;

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS visible_rows,
# MAGIC     COUNT(DISTINCT Country) AS visible_countries,
# MAGIC     COUNT_IF(Country <> 'United Kingdom') AS non_uk_rows,
# MAGIC     COUNT(CustomerID) AS visible_customer_ids
# MAGIC FROM retail_governance.silver.retail_clean;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Revoke USER Test
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC REVOKE SELECT ON TABLE retail_governance.gold.daily_sales_by_country
# MAGIC FROM `employee@example.com`;