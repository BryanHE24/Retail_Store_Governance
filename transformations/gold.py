from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(name="retail_governance.gold.daily_sales_by_country")
def daily_sales_by_country():
    sales = spark.read.table("retail_governance.silver.retail_clean")
    amount = F.col("line_amount_gbp")
    is_cancellation = F.col("is_cancellation")

    return (
        sales
        .withColumn("sales_date", F.to_date("InvoiceDate"))
        .groupBy("sales_date", "Country")
        .agg(
            F.sum(F.when(~is_cancellation, amount).otherwise(0))
            .alias("gross_sales_gbp"),
            F.sum(F.when(is_cancellation, -amount).otherwise(0))
            .alias("cancellation_value_gbp"),
            F.sum(amount).alias("net_sales_gbp"),
        )
        .withColumn("sales_month", F.trunc("sales_date", "month"))
    )
      