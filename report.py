# Databricks notebook source
# MAGIC %md ## Superstore Streaming Pipeline - Analytics Report

# COMMAND ----------

import plotly.express as px

dbutils.widgets.text("dbname", "")
dbname = dbutils.widgets.get("dbname")

# COMMAND ----------

# MAGIC %md ### Sales by Region & Category

# COMMAND ----------

df_region = spark.read.table(f"databricks_learning.{dbname}.superstore_sales_by_region_category").toPandas()

fig = px.bar(df_region, x="region", y="total_sales", color="category", barmode="group",
             labels={"total_sales": "Total Sales ($)", "region": "Region"},
             title="Total Sales by Region and Category", height=400)
fig.update_layout(plot_bgcolor="white")
displayHTML(fig.to_html(full_html=False))

# COMMAND ----------

# MAGIC %md ### Profit by Region & Category

# COMMAND ----------

fig2 = px.bar(df_region, x="region", y="total_profit", color="category", barmode="group",
              labels={"total_profit": "Total Profit ($)", "region": "Region"},
              title="Total Profit by Region and Category", height=400)
fig2.update_layout(plot_bgcolor="white")
displayHTML(fig2.to_html(full_html=False))

# COMMAND ----------

# MAGIC %md ### Top 20 Products by Sales

# COMMAND ----------

df_products = (
    spark.read.table(f"databricks_learning.{dbname}.superstore_top_products")
    .toPandas().head(20)
)

fig3 = px.bar(df_products, x="product_name", y="total_sales", color="category",
              labels={"total_sales": "Total Sales ($)", "product_name": "Product"},
              title="Top 20 Products by Total Sales", height=500)
fig3.update_layout(plot_bgcolor="white", xaxis_tickangle=-45)
displayHTML(fig3.to_html(full_html=False))

# COMMAND ----------

# MAGIC %md ### Monthly Sales Trend

# COMMAND ----------

df_trend = spark.read.table(f"databricks_learning.{dbname}.superstore_monthly_trend").toPandas()

fig4 = px.line(df_trend, x="month", y="total_sales",
               labels={"total_sales": "Total Sales ($)", "month": "Month"},
               title="Monthly Sales Trend (Streaming)", markers=True, height=400)
fig4.update_layout(plot_bgcolor="white")
displayHTML(fig4.to_html(full_html=False))

# COMMAND ----------

# MAGIC %md ### Full Dataset

# COMMAND ----------

display(spark.read.table(f"databricks_learning.{dbname}.superstore_clean"))
