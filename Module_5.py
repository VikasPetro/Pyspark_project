from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast

spark = SparkSession.builder \
.appName('Olist Ecommerce Performance Optimization')\
.config('spark.executor.memory', '6g')\
.config('spark.executor.cores','4')\
.config('spark.executor.instances','2')\
.config('spark.driver.memory', '4g')\
.config('spark.driver.maxResultSize', '2g')\
.config('spark.sql.shuffle.partitions', '64')\
.config('spark.default.parallelism', '64')\
.config('spark.sql.adaptive.enabled', 'true')\
.config('spark.sql.adaptive.coalescePartitions.enabled', 'true')\
.config('spark.sql.adaptive.autoBroadcastJoinThreshold', 20971520)\
.config("spark.sql.files.maxPartitionBytes", "64MB")\
.config('spark.sql.files.openCostInBytes', '2MB')\
.config('spark.memory.fraction', 0.8)\
.config('spark.memory.storageFraction', 0.2)\
.getOrCreate()

path = 'olist_files'
customers_df = spark.read.csv(path + '/olist_customers_dataset.csv', header=True, inferSchema=True);
orders_df = spark.read.csv(path + '/olist_orders_dataset.csv', header=True, inferSchema=True)
order_items_df = spark.read.csv(path + '/olist_order_items_dataset.csv', header=True, inferSchema=True)
payments_df = spark.read.csv(path + '/olist_order_payments_dataset.csv', header=True, inferSchema=True)
reviews_df = spark.read.csv(path + '/olist_order_reviews_dataset.csv', header=True, inferSchema=True)
products_df = spark.read.csv(path + '/olist_products_dataset.csv', header=True, inferSchema=True)
sellers_df = spark.read.csv(path + '/olist_sellers_dataset.csv', header=True, inferSchema=True)
geolocation_df = spark.read.csv(path + '/olist_geolocation_dataset.csv', header=True, inferSchema=True)
category_translations_df = spark.read.csv(path + '/product_category_name_translation.csv', header=True, inferSchema=True)

full_orders_df = spark.read.parquet('olist_proc')

full_orders_df.printSchema()

# save as parquet in hdfs

full_orders_df.write.mode('overwrite').parquet('olist_proc')

full_orders_df.write.mode('overwrite').saveAsTable('full_orders_details')

spark.sql('show tables')