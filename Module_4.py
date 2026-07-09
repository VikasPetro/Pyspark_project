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

# Broadcast
full_orders_df = spark.read.parquet('olist_proc')

customers_broadcast_df = broadcast(customers_df)
optimized_broadcast_join = full_orders_df.join(customers_broadcast_df, 'customer_id')

# Sort And Merge Join

sorted_customers_df = customers_df.sortWithinPartitions('customer_id')
sorted_orders_df = full_orders_df.sortWithinPartitions('customer_id')
optimizes_merge_full_orders_df = sorted_orders_df.join(sorted_customers_df,'customer_id')

# bucket join

bucketed_customers_df = customers_df.repartition(10,'customer_id')
bucketed_orders_df = full_orders_df.repartition(10,'customer_id')

bucket_join_df = bucketed_orders_df.join(bucketed_customers_df,'customer_id')


# Skew Join Handling

skew_handled_join = full_orders_df.join(customers_df,'customer_id')