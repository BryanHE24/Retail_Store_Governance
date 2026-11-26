# Retail Store Governance Lab

What happens when two people run the same query on a sales table? In this Databricks lab, an Employee could see UK transactions with customer IDs hidden, while a Manager could see transactions from every country and the customer IDs available in the source. Both could use the same sales summary in Power BI.

## How it works

1. **Bronze** uses Auto Loader to ingest 541,909 invoice lines from the UCI Online Retail dataset.
2. **Silver** cleans and types the data, keeps valid cancellations, and sends 1,338 rejected rows to quarantine. Unity Catalog filters rows and masks customer IDs when users query the clean table.
3. **Gold** summarizes gross sales, cancellations, and net sales by day and country. Power BI reads the summary through DirectQuery.

![Power BI dashboard showing retail sales, cancellations, and net sales by country and year](assets/power-bi-dashboard.png)

## What I verified

| Silver query result | Employee | Manager |
| --- | ---: | ---: |
| Rows visible | 494,140 | 540,571 |
| Countries visible | 1 (United Kingdom) | 38 |
| Rows with a visible customer ID | 0 | 406,829 |

The Employee account was denied access to the raw files, Bronze table, and quarantine. I also verified that revoking and restoring Gold access worked, traced the lineage from Bronze to Gold, and matched the Power BI totals to Databricks.

## Run the lab

1. Create the `retail_governance` catalog with `bronze`, `silver`, and `gold` schemas. Create the `source_files` volume in Bronze and upload the [UCI Online Retail dataset](https://archive.ics.uci.edu/dataset/352/online+retail) as `online_retail.csv`.
2. In [Exploration.sql](explorations/Exploration.sql), replace `manager@example.com` with your Manager login and run the cell that creates the row filter and column mask functions.
3. Add the [three transformation files](transformations/) to a Lakeflow Spark Declarative Pipeline. Set its default catalog and schema to `retail_governance.bronze`, then run it as Manager.
4. In [GOVERNANCE.py](explorations/GOVERNANCE.py), replace `employee@example.com` with your Employee login. Run the grants as the owner, then run the test queries in separate Employee and Manager sessions.
