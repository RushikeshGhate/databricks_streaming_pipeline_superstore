import dlt
from pyspark.sql.functions import col, to_timestamp

# Map original CSV column names (with spaces/slashes) to clean Delta-safe names
COLUMN_RENAMES = {
    "Row ID":        "row_id",
    "Order ID":      "order_id",
    "Order Date":    "order_date",
    "Ship Date":     "ship_date",
    "Ship Mode":     "ship_mode",
    "Customer ID":   "customer_id",
    "Customer Name": "customer_name",
    "Country/Region":"country_region",
    "City":          "city",
    "State/Province":"state_province",
    "Postal Code":   "postal_code",
    "Region":        "region",
    "Product ID":    "product_id",
    "Category":      "category",
    "Sub-Category":  "sub_category",
    "Product Name":  "product_name",
    "Sales":         "sales",
    "Quantity":      "quantity",
    "Discount":      "discount",
    "Profit":        "profit",
    "event_time":    "event_time",
}


@dlt.table(comment="Raw Superstore records - ingested via Auto Loader with Delta-safe column names.")
def superstore_raw():
    volume_path = spark.conf.get("volume_path")
    df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation", f"{volume_path}/_schema")
        .load(f"{volume_path}/")
    )
    # Rename all columns to Delta-safe names (no spaces or special chars)
    for original, clean in COLUMN_RENAMES.items():
        if original in df.columns:
            df = df.withColumnRenamed(original, clean)
    return df


@dlt.table(comment="Cleaned Superstore records - nulls removed, types enforced.")
@dlt.expect("valid order id", "order_id is not null")
@dlt.expect("positive sales",  "sales > 0")
def superstore_clean():
    df = dlt.read_stream("superstore_raw")
    df = df.filter(col("order_id").isNotNull())
    df = df.filter(col("sales").cast("double") > 0)
    df = df.withColumn("sales",      col("sales").cast("double"))
    df = df.withColumn("profit",     col("profit").cast("double"))
    df = df.withColumn("quantity",   col("quantity").cast("int"))
    df = df.withColumn("discount",   col("discount").cast("double"))
    df = df.withColumn("event_time", to_timestamp(col("event_time")))
    return df
