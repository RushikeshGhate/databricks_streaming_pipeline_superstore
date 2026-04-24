import dlt
from pyspark.sql.functions import col, sum as _sum, avg, count, round as _round


@dlt.table(comment="Sales aggregated by Region and Category.")
def superstore_sales_by_region_category():
    df = dlt.read("superstore_clean")
    return (
        df.groupBy("region", "category")
        .agg(
            _round(_sum("sales"),   2).alias("total_sales"),
            _round(_sum("profit"),  2).alias("total_profit"),
            _round(avg("discount"), 4).alias("avg_discount"),
            count("order_id").alias("order_count"),
        )
        .orderBy("region", "category")
    )


@dlt.table(comment="Top products ranked by total sales.")
def superstore_top_products():
    df = dlt.read("superstore_clean")
    return (
        df.groupBy("product_name", "category", "sub_category")
        .agg(
            _round(_sum("sales"),  2).alias("total_sales"),
            _round(_sum("profit"), 2).alias("total_profit"),
            count("order_id").alias("order_count"),
        )
        .orderBy(col("total_sales").desc())
    )


@dlt.table(comment="Monthly sales trend aggregated from streaming data.")
def superstore_monthly_trend():
    from pyspark.sql.functions import date_trunc
    df = dlt.read("superstore_clean")
    return (
        df.withColumn("month", date_trunc("month", col("event_time")))
        .groupBy("month")
        .agg(
            _round(_sum("sales"),  2).alias("total_sales"),
            _round(_sum("profit"), 2).alias("total_profit"),
            count("order_id").alias("order_count"),
        )
        .orderBy("month")
    )
