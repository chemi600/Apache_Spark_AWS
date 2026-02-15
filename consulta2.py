from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder \
        .master("spark://10.0.0.11:7077") \
        .appName("Consulta 2") \
        .getOrCreate()

order_items = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("s3a://aws-s3-spark-bda/comercio360/raul/raw/order_items.csv")

orders = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("s3a://aws-s3-spark-bda/comercio360/raul/raw/orders.csv")

products = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("s3a://aws-s3-spark-bda/comercio360/raul/raw/products.csv")

order_items_enriched = order_items.withColumn(
    "importe_linea",
    F.col("quantity") * F.col("unit_price")
)


df = order_items_enriched \
    .join(orders, "order_id") \
    .join(products, "product_id")


df = df.withColumn(
    "year_month",
    F.date_format("order_date", "yyyy-MM")
)

resultado = df.groupBy("year_month", "category") \
    .agg(
        F.countDistinct("customer_id").alias("clientes_unicos"),
        F.countDistinct("order_id").alias("num_pedidos"),
        F.sum("importe_linea").alias("importe_total")
    ) \
    .withColumn(
        "ticket_media",
        F.col("importe_total") / F.col("num_pedidos")
    ) \
    .orderBy("year_month", "category")

resultado.show()

resultado.write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv("s3a://aws-s3-spark-bda/resultado_/consulta2_csv/")

resultado.write \
    .mode("overwrite") \
    .parquet("s3a://aws-s3-spark-bda/resultado_/consulta2_parquet/")

# spark-submit --deploy-mode client --master spark://10.0.0.11:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 /opt/spark-apps/consulta2.py