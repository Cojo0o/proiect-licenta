import os
os.environ["HADOOP_HOME"] = r"E:\hadoop"
os.environ["PATH"] += r";E:\hadoop\bin"

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

JDBC_URL = "jdbc:postgresql://localhost:5432/medallion_db"
DB_PROPERTIES = {
    "user": "postgres",
    "password": "postgrespassword",
    "driver": "org.postgresql.Driver"
}

def get_spark_session():
    spark = (
        SparkSession.builder
        .appName("Olist_Bronze_To_Silver")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
        .config("spark.local.dir", r"E:\spark_temp")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark

def transform_customers(spark):
    print("Procesam customers...")
    df_raw = spark.read.jdbc(url=JDBC_URL, table="bronze.raw_customers", properties=DB_PROPERTIES)
    
    df_silver = (
        df_raw
        .dropDuplicates(["customer_id"])
        .dropna(subset=["customer_id", "customer_state"])
        .withColumn("customer_city", F.lower(F.trim(F.col("customer_city"))))
        .withColumn("customer_state", F.upper(F.trim(F.col("customer_state"))))
        .withColumn("customer_zip_code_prefix", F.lpad(F.col("customer_zip_code_prefix").cast("string"), 5, "0"))
    )
    
    df_silver.write.jdbc(url=JDBC_URL, table="silver.customers", mode="overwrite", properties=DB_PROPERTIES)
    print(f" -> Salvat in silver.customers: {df_silver.count()} randuri.")

def transform_orders(spark):
    print("Inspectam orders...")
    df_raw = spark.read.jdbc(url=JDBC_URL, table="bronze.raw_orders", properties=DB_PROPERTIES)

    df_silver = (
        df_raw
        .dropDuplicates(["order_id"])
        .dropna(subset=["order_id", "customer_id","order_purchase_timestamp"])
        .withColumn("order_status", F.trim(F.col("order_status")))
        .withColumn("order_purchase_timestamp", F.to_timestamp(F.col("order_purchase_timestamp")))
        .withColumn("order_approved_at",F.to_timestamp(F.col("order_approved_at")))
        .withColumn("order_delivered_carrier_date",F.to_timestamp(F.col("order_delivered_carrier_date")))
        .withColumn("order_delivered_customer_date",F.to_timestamp(F.col("order_delivered_customer_date")))
        .withColumn("order_estimated_delivery_date",F.to_timestamp(F.col("order_estimated_delivery_date")))
    )
    df_silver.write.jdbc(url=JDBC_URL, table="silver.orders", mode="overwrite", properties=DB_PROPERTIES)
    print(f" -> Salvat in silver.orders: {df_silver.count()} randuri.")

def transform_order_items(spark):
    print("Inspectam order_items...")
    df_raw = spark.read.jdbc(url=JDBC_URL, table = "bronze.raw_order_items", properties=DB_PROPERTIES)

    df_silver = (
        df_raw
        .dropDuplicates(["order_id", "order_item_id"])
        .dropna(subset=["order_id", "order_item_id", "product_id", "seller_id", "price"])
        .withColumn("order_item_id",F.col("order_item_id").cast("int"))
        .withColumn("shipping_limit_date", F.to_timestamp(F.col("shipping_limit_date")))
        .withColumn("freight_value", F.col("freight_value").cast("double"))
        .withColumn("price", F.col("price").cast("double"))
        .filter((F.col("price") > 0) & (F.col("freight_value") >= 0))
    )
    df_silver.write.jdbc(url=JDBC_URL, table="silver.order_items", mode="overwrite", properties=DB_PROPERTIES)
    print(f" -> Salvat in silver.order_items: {df_silver.count()} randuri.")

def transform_products(spark):
    print("Procesam products si traducerile...")
    df_prod = spark.read.jdbc(url=JDBC_URL, table="bronze.raw_products", properties=DB_PROPERTIES)
    df_transf = spark.read.jdbc(url=JDBC_URL, table="bronze.raw_product_category_name_translation", properties=DB_PROPERTIES)

    df_transf_clean = (
        df_transf
        .dropDuplicates(["product_category_name"])
        .withColumn("product_category_name", F.lower(F.trim(F.col("product_category_name"))))
        .withColumn("product_category_name_english", F.lower(F.trim(F.col("product_category_name_english"))))
    )

    df_silver = (
        df_prod
        .dropDuplicates(["product_id"])
        .dropna(subset=["product_id"])
        .withColumn("product_category_name", F.lower(F.trim(F.col("product_category_name"))))
        .withColumnRenamed("product_name_lenght", "product_name_length")
        .withColumnRenamed("product_description_lenght", "product_description_length")
        .withColumn("product_name_length", F.col("product_name_length").cast("int"))
        .withColumn("product_description_length", F.col("product_description_length").cast("int"))
        .withColumn("product_photos_qty", F.col("product_photos_qty").cast("int"))
        .join(df_transf_clean, on="product_category_name", how="left")
        .withColumn(
            "category_name",
            F.coalesce(F.col("product_category_name_english"), F.col("product_category_name"), F.lit("unknown"))
        )
        .drop("product_category_name", "product_category_name_english")
    )

    df_silver.write.jdbc(url=JDBC_URL, table="silver.products", mode="overwrite", properties=DB_PROPERTIES)
    print(f" -> Salvat in silver.products: {df_silver.count()} randuri.")

   

def main():
    spark = get_spark_session()
    try:
        '''transform_customers(spark)
        transform_orders(spark)
        transform_order_items(spark)'''
        transform_products(spark)
    except Exception as e:
        print(f"Eroare in pipeline-ul Silver: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()