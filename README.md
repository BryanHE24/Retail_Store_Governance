# Retail Store Governance Lab on Databricks

**Bryan Herrera · November 25, 2026**

This lab took 541,909 retail invoice lines through Bronze, Silver, and Gold, then connected the Gold aggregates to Power BI. The governance test asked whether two Databricks identities querying the same Silver table would see different rows and customer IDs. Employee saw 494,140 UK rows with every customer ID masked. Manager saw 540,571 rows across 38 countries and 406,829 non-null customer IDs.

## 1. Dataset and architecture

The source was the UCI Online Retail dataset, which records invoice lines from a UK-based online retailer from December 1, 2010 through December 9, 2011. Its eight source fields are `InvoiceNo`, `StockCode`, `Description`, `Quantity`, `InvoiceDate`, `UnitPrice`, `CustomerID`, and `Country`. Invoice numbers starting with `C` indicate cancellations. Monetary amounts are in GBP. [UCI dataset and attribution](https://archive.ics.uci.edu/dataset/352/online+retail)

| Unity Catalog object | Purpose |
| --- | --- |
| `/Volumes/retail_governance/bronze/source_files/online_retail.csv` | Source CSV in a Unity Catalog volume |
| `retail_governance.bronze.retail_raw` | Auto Loader streaming table with source values preserved as strings and the source filename captured |
| `retail_governance.silver.retail_clean` | Typed invoice lines with signed GBP amounts, a country row filter, and a customer ID mask |
| `retail_governance.silver.retail_quarantine` | Invalid invoice lines with rejection reasons |
| `retail_governance.gold.daily_sales_by_country` | One row per sales date and country, queried from Power BI |
| `retail_governance.silver.retail_country_filter` and `retail_customer_mask` | SQL user-defined functions behind the Silver access controls |

## 2. From raw invoices to report-ready totals

### Bronze processing and profiling

The Online Retail workbook was represented as a CSV in the Bronze volume. Auto Loader ingested it into a streaming table. Keeping the source values as strings made type conversion an explicit Silver step. The source filename made it possible to trace records back to their input file. [Auto Loader with Unity Catalog](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/unity-catalog)

| Bronze check | Result | How it informed Silver |
| --- | ---: | --- |
| Loaded invoice lines | 541,909 | Baseline for reconciliation |
| Missing customer IDs | 135,080 | Missing IDs were allowed because the line still contributes to sales reporting |
| Exact-match groups | 4,879 | Flagged during profiling. No blanket deduplication was applied |
| Cancellation lines | 9,288 | Kept valid cancellation lines so they could reduce net sales |
| Date and price parsing | Parseable in profiling | Converted source strings to timestamp and decimal types |

### Silver cleaning and quarantine

The PySpark transformation parsed invoice dates, typed quantities and prices, retained customer IDs as nullable strings, and calculated `line_amount_gbp` as quantity × unit price. Valid cancellations retained their negative amount. The accepted rows went into `retail_clean` and failed rows went into `retail_quarantine` with a reason.

| Reconciliation | Rows |
| --- | ---: |
| Bronze input | 541,909 |
| Silver clean | 540,571 |
| Silver quarantine | 1,338 |

An independent check of the source workbook reproduced the split with two rules: 1,336 lines had a negative quantity without a cancellation invoice, and 2 lines had a negative unit price. These groups did not overlap. Zero-price lines were retained under those checks. Exact-match rows were retained, and customer ID was optional. **540,571 + 1,338 = 541,909.**

### Gold metrics

Gold aggregated clean lines by date and country. Gross sales sum accepted sales amounts. Cancellation value is reported as a positive magnitude. Net sales subtract cancellation value from gross sales. The recorded full-dataset net was **£9,769,872.0540**. An independent workbook calculation reproduced that total and yielded **1,716 date-country combinations**.

| Full-dataset KPI | GBP |
| --- | ---: |
| Gross sales | 10,666,684.5440 |
| Cancellation value | 896,812.4900 |
| Net sales | 9,769,872.0540 |

The Gold refresh ran as Manager, which could read every country from the protected Silver table. Gold was a separate aggregate with its own grants. It contained no customer IDs and intentionally exposed the all-country aggregate to Employee. This is an important part of the lab design because the Silver geography rule applied to Silver queries.

## 3. Unity Catalog governance implementation and tests

### Roles and access

| Object or behavior | Employee | Manager |
| --- | --- | --- |
| Silver clean rows | United Kingdom only | All countries |
| Silver `CustomerID` | Returned as `NULL` | Original values where present |
| Bronze raw, source-volume files, Silver quarantine | Direct reads denied | Direct-read results were not recorded |
| Gold daily sales by country | Read allowed when granted | Read allowed and used for the Gold refresh |

Prepare separate Employee and Manager test identities. Assign them to the corresponding account groups, give them access to the workspace and SQL warehouse, and verify that the Employee identity does not also belong to the Manager group. Object access and fine-grained controls worked together. Readers needed `USE CATALOG`, `USE SCHEMA` for each approved schema, and `SELECT` on the approved table. The Silver mask and filter ran at query time. Direct file access uses the separate `READ VOLUME` privilege. Broad catalog or schema grants can be inherited, so checking the effective reader access mattered. [Unity Catalog privileges](https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/privileges-reference) · [Row filters and column masks](https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks)

### Policy logic and grants

The lab attached two SQL functions to the Silver table. `retail_country_filter` allowed managers to see the complete table and limited other authorized readers to the United Kingdom. `retail_customer_mask` returned the stored customer ID for managers and `NULL` for other authorized readers.

The SQL below reconstructs the applied behavior using the observed table and function names. Substitute your account-group names for `retail_managers` and `retail_employees`. Run as an authorized owner after creating the clean and Gold tables. The statements show how to attach the controls to an existing table.

```sql
CREATE OR REPLACE FUNCTION retail_governance.silver.retail_country_filter(
  country STRING
)
RETURNS BOOLEAN
RETURN is_account_group_member('retail_managers')
    OR country = 'United Kingdom';

CREATE OR REPLACE FUNCTION retail_governance.silver.retail_customer_mask(
  customer_id STRING
)
RETURNS STRING
RETURN CASE
  WHEN is_account_group_member('retail_managers') THEN customer_id
  ELSE CAST(NULL AS STRING)
END;

ALTER TABLE retail_governance.silver.retail_clean
  SET ROW FILTER retail_governance.silver.retail_country_filter ON (Country);

ALTER TABLE retail_governance.silver.retail_clean
  ALTER COLUMN CustomerID SET MASK retail_governance.silver.retail_customer_mask;

-- Repeat these grants for the manager group.
GRANT USE CATALOG ON CATALOG retail_governance TO `retail_employees`;
GRANT USE SCHEMA ON SCHEMA retail_governance.silver TO `retail_employees`;
GRANT USE SCHEMA ON SCHEMA retail_governance.gold TO `retail_employees`;
GRANT SELECT ON TABLE retail_governance.silver.retail_clean TO `retail_employees`;
GRANT SELECT ON TABLE retail_governance.gold.daily_sales_by_country TO `retail_employees`;
```

### Test 1 · Query the same Silver table as Employee and Manager

Run the same aggregate query in separate authenticated sessions. Confirm the identity and group membership so that the result reflects the intended role. The non-null ID count is an invoice-line count.

```sql
SELECT
  session_user() AS test_identity,
  is_account_group_member('retail_managers') AS is_manager;

SELECT
  COUNT(*) AS visible_rows,
  COUNT(DISTINCT Country) AS visible_countries,
  COUNT_IF(Country <> 'United Kingdom') AS non_uk_rows,
  COUNT(CustomerID) AS visible_customer_ids
FROM retail_governance.silver.retail_clean;
```

| Test measurement | Employee observed | Manager observed |
| --- | ---: | ---: |
| Visible rows | 494,140 | 540,571 |
| Visible countries | 1 | 38 |
| Non-UK rows | 0 | 46,431 |
| Non-null customer IDs | 0 | 406,829 |

The row filter accounted for the 46,431-row difference. The mask was verified separately through the visible-ID count, which dropped to zero for Employee while the UK rows remained queryable.

### Test 2 · Attempt direct reads of restricted objects

The Employee account was denied access to the raw Bronze table, the quarantine table, and the source-volume file. These checks verified that Employee could not retrieve the underlying records through another project object. Run each query independently because the permission error is the expected outcome.

```sql
SELECT * FROM retail_governance.bronze.retail_raw LIMIT 1;
SELECT * FROM retail_governance.silver.retail_quarantine LIMIT 1;

SELECT *
FROM read_files(
  '/Volumes/retail_governance/bronze/source_files/online_retail.csv',
  format => 'csv',
  header => true
)
LIMIT 1;
```

### Test 3 · Revoke and restore Employee access to Gold

1. As Employee, query Gold and confirm the total of **£9,769,872.0540**.
2. As the owner, revoke Employee's `SELECT` on Gold. The first attempt targeted Manager by mistake, so the test was repeated with Employee as the grant recipient.
3. As Employee, rerun the Gold query and confirm that access is denied.
4. Restore Employee's `SELECT` in Catalog Explorer and rerun the query as Employee to confirm access is restored. The SQL equivalent of the restore is shown below.

```sql
-- Employee query used before, during, and after the access change.
SELECT SUM(net_sales_gbp) AS net_sales_gbp
FROM retail_governance.gold.daily_sales_by_country;

-- Owner actions. Run the Employee query between these statements.
REVOKE SELECT ON TABLE retail_governance.gold.daily_sales_by_country
FROM `retail_employees`;

GRANT SELECT ON TABLE retail_governance.gold.daily_sales_by_country
TO `retail_employees`;
```

If a role can still read after its direct grant is revoked, check `SHOW GRANTS`, inherited privileges at the schema and catalog, and other group memberships.

### Test 4 · Inspect lineage

In Catalog Explorer, open the Gold table, select **Lineage**, and follow its upstream dependencies. The lab verified **`retail_raw` → `retail_clean` → `daily_sales_by_country`**. That chain links the reporting table back to the original invoice lines and identifies the downstream table affected by a Silver change. [Unity Catalog lineage](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)

## 4. Power BI DirectQuery and reconciliation

Power BI Desktop connected to a Databricks SQL warehouse through the Databricks connector using OAuth and **DirectQuery**. The report used Gold for its gross sales, cancellations, and net sales cards, monthly net sales trend, country comparison, and date and country slicers. The report checked aggregate accuracy and filter behavior. The Employee and Manager policy results came from Databricks sessions. [Connect Power BI Desktop to Databricks](https://docs.databricks.com/aws/en/partners/bi/power-bi/desktop)

| Report selection | Observed or reconciled result |
| --- | --- |
| Full dataset | Power BI displayed **9.77M** net, matching the Databricks total of **£9,769,872.0540** after rounding |
| December 1–31, 2010, all countries | Power BI displayed **748.96K** net. The workbook check yielded **£748,957.02** |
| December 1, 2010–March 3, 2011, United Kingdom | Matched Databricks at **£1,790,628.30** gross, **£221,049.71** cancellation value, and **£1,569,578.59** net |

```sql
SELECT
  ROUND(SUM(gross_sales_gbp), 2) AS gross_sales_gbp,
  ROUND(SUM(cancellation_value_gbp), 2) AS cancellation_value_gbp,
  ROUND(SUM(net_sales_gbp), 2) AS net_sales_gbp
FROM retail_governance.gold.daily_sales_by_country
WHERE Country = 'United Kingdom'
  AND sales_date BETWEEN DATE '2010-12-01' AND DATE '2011-03-03';
```

## 5. Scope and blog handoff

**Completed:** Auto Loader ingestion, Bronze profiling, PySpark Silver and quarantine, daily country-level Gold, Unity Catalog grants, Silver row filtering and masking, access-denial tests, Gold revoke and restore, lineage verification, and Power BI Desktop DirectQuery reconciliation.

**Certification topics outside the completed tests:** Governed-tag ABAC and external-to-managed table conversion. This lab used table-level UDFs for fine-grained access. ABAC can apply tag-based policies across matching objects, and `ALTER TABLE … SET MANAGED` applies to eligible external tables. A Power BI Service deployment and viewer-identity tests were outside the lab. [ABAC versus table-level controls](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/abac-vs-rls-cm) · [External-to-managed conversion](https://docs.databricks.com/aws/en/tables/convert-to-managed)

**Suggested article angle:** *Two people queried the same Databricks table and got different results.* Lead with the Employee and Manager counts, then show how the raw invoices became trusted sales metrics, how Unity Catalog changed the visibility of the same table, and how Power BI tied back to Gold. The contrast between UK-only invoice detail and approved all-country aggregates is the clearest design decision to explain.

**Visual evidence for the article:** Use the role-results table and the verified lineage chain. The Power BI screenshots supplied with the lab show full-dataset KPIs (`20261125-230442`), the December date filter (`20261125-231637`), and the UK reconciliation (`20261125-232220`).
