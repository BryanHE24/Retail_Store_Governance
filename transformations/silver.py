from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view()
def retail_checked():
    bronze = spark.read.table("retail_governance.bronze.retail_raw")

    typed = (
        bronze
        .withColumn("invoice_ts", F.col("InvoiceDate").try_cast("timestamp"))
        .withColumn("units", F.col("Quantity").try_cast("int"))
        .withColumn("price_gbp", F.col("UnitPrice").try_cast("decimal(18, 4)"))
        .withColumn("is_cancellation", F.upper(F.trim("InvoiceNo")).startswith("C"))
    )

    invoice = F.trim("InvoiceNo")
    country = F.trim("Country")
    units = F.col("units")
    price = F.col("price_gbp")
    cancellation = F.col("is_cancellation")

    reason = (
        F.when(invoice.isNull() | (invoice == ""), "Missing invoice number")
        .when(F.col("invoice_ts").isNull(), "Invalid invoice date")
        .when(country.isNull() | (country == ""), "Missing country")
        .when(price.isNull() | (price < 0), "Invalid unit price")
        .when(units.isNull() | (units == 0), "Invalid quantity")
        .when((units < 0) & ~cancellation, "Negative quantity on non-cancellation")
        .when((units > 0) & cancellation, "Positive quantity on cancellation")
    )

    return typed.withColumn("quarantine_reason", reason)


@dp.materialized_view(
    name="retail_governance.silver.retail_clean",
    schema="""
        InvoiceNo STRING,
        StockCode STRING,
        Description STRING,
        InvoiceDate TIMESTAMP,
        Quantity INT,
        UnitPrice DECIMAL(18, 4),
        CustomerID STRING MASK retail_governance.silver.retail_customer_mask,
        Country STRING,
        line_amount_gbp DECIMAL(29, 4),
        is_cancellation BOOLEAN,
        source_file STRING
    """,
    row_filter=(
        "ROW FILTER retail_governance.silver.retail_country_filter ON (Country)"
    ),
)
def retail_clean():
    customer_id = F.trim("CustomerID")

    return (
        spark.read.table("retail_checked")
        .filter(F.col("quarantine_reason").isNull())
        .select(
            F.trim("InvoiceNo").alias("InvoiceNo"),
            "StockCode", "Description",
            F.col("invoice_ts").alias("InvoiceDate"),
            F.col("units").alias("Quantity"),
            F.col("price_gbp").alias("UnitPrice"),
            F.when(customer_id != "", customer_id).alias("CustomerID"),
            F.trim("Country").alias("Country"),
            (F.col("units") * F.col("price_gbp")).alias("line_amount_gbp"),
            "is_cancellation", "source_file",
        )
    )


@dp.materialized_view(name="retail_governance.silver.retail_quarantine")
def retail_quarantine():
    return spark.read.table("retail_checked").filter(
        F.col("quarantine_reason").isNotNull()
    )