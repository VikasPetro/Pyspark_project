from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.ml.feature import Imputer
from pyspark.sql.window import Window
spark = SparkSession.builder \
    .appName("MyApp") \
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
# category_translations_df = spark.read.csv(path + '/product_category_name_translation.csv', header=True, inferSchema=True)

# orders_df.cache()
# customers_df.cache()
# order_items_df.cache()

orders_items_joined_df = orders_df.join(order_items_df, 'order_id', 'inner')
orders_items_products_df = orders_items_joined_df.join(products_df, 'product_id', 'inner')
order_items_products_sellers_df = orders_items_products_df.join(broadcast(sellers_df), 'seller_id', 'inner')
full_orders_df = order_items_products_sellers_df.join(customers_df, 'customer_id', 'inner')

# full_orders_df = full_orders_df.join(broadcast(geolocation_df), full_orders_df.customer_zip_code_prefix == geolocation_df.geolocation_zip_code_prefix, 'left')
# full_orders_df = full_orders_df.join(broadcast(reviews_df), 'order_id', 'left')
# full_orders_df = full_orders_df.join(payments_df, 'order_id', 'left')

# full_orders_df.cache()

# seller_revenue_df = full_orders_df.groupBy('seller_id').agg(sum('price'))
# seller_revenue_df.show();

# # total orders per Customer
# customer_order_count_df = full_orders_df.groupBy('customer_id')\
# .agg(count('order_id').alias('total_orders'))\
# .orderBy(desc('total_orders'))

# customer_order_count_df.show()

# #Average Review Score Per Seller
# seller_review_df = full_orders_df.groupBy('seller_id')\
# .agg(avg('review_score').alias('avg_review_score'))\
# .orderBy(desc('avg_review_score'))

# seller_review_df.show()

# # Top Most Sold Products
# top_products_df = full_orders_df.groupBy('product_id')\
# .agg(count('order_id').alias('avg_review_score'))\
# .orderBy(desc('avg_review_score'))\
# .limit(10)
# top_products_df.show()

# # Dense Rank of sellers based on revenue
# window_spec = Window.partitionBy('seller_id').orderBy(desc('price'))


# # Rank Top Selling Products Per Seller
# top_seller_products_df = full_orders_df.withColumn('rank',rank().over(window_spec)).filter(col('rank')<=5)
# top_seller_products_df.select('seller_id','price','rank').show()

# # Total Revenue & Average Order Value (AOV) Per Customer
customer_spending_df = full_orders_df.groupBy('customer_id')\
.agg(
    count('order_id').alias('total_orders'),
    sum('price').alias('total_spent'),
    round(avg('price'),2).alias('AOV')
)\
.orderBy(desc('total_spent'))
# customer_spending_df.show()

# # Seller Performance Metrics (Revenue, Average Review Score, Order Count)
# seller_performance_df = full_orders_df.groupBy('seller_id')\
# .agg(
#     count('order_id').alias('total_orders'),
#     sum('price').alias('total_revenue'),
#     round(avg('review_score'),2).alias('avg_review_score'),
#     round(stddev('price'),2).alias('price_variability')
# )\
# .orderBy(desc('total_revenue'))
# seller_performance_df.show()

# # Product Popularity Metrics

# product_metrics_df = full_orders_df.groupBy('product_id')\
# .agg(
#     count('order_id').alias('total_sales'),
#     sum('price').alias('total_revenue'),
#     round(avg('price'),2).alias('avg_price'),
#     round(stddev('price'),2).alias('price_volatility'),\
#     collect_set('seller_id').alias('unique_sellers')
# )\
# .orderBy(desc('total_sales'))
# product_metrics_df.show()

# # Monthlyf revenue and Order Count Trend ---> pending

# # Customer Retention Analysis ( First & Last Order)

# customer_retention_df = full_orders_df.groupBy('customer_id')\
# .agg(
#     first('order_purchase_timestamp').alias('first_order_date'),
#     last('order_purchase_timestamp').alias('last_order_date'),
#     count('order_id').alias('total_orders'),
#     round(avg('price'),2).alias('aov')
# )\
# .orderBy(desc('total_orders'))

# customer_retention_df.show()

# Order Status Flag
full_orders_df = full_orders_df.withColumn('is_delivered', when(col('order_status') == 'delivered',1).otherwise(0))\
.withColumn('is_canceled',when(col('order_status') == 'canceled',1).otherwise(0))
full_orders_df.select('order_id','is_delivered','is_canceled').show()

# Order Revenue Calculation
full_orders_df = full_orders_df.withColumn('order_revenue', col('price') + col('freight_value'))
full_orders_df.select('price','freight_value','order_revenue').show()

# Customer Segmentation Based on Spending

customer_spending_df = customer_spending_df.withColumn(
    'spending_segment', when(col('AOV') > 1200, 'High-value')
    .when((col('AOV') < 1200) & (col('AOV') >= 700), 'Medium-value')
    .otherwise('Low-value')
)

full_orders_df = full_orders_df.join(customer_spending_df.select('customer_id','spending_segment'),'customer_id',how='left')

full_orders_df.select('customer_id','spending_segment').show()

# Hourly Orders Distributed
full_orders_df = full_orders_df.withColumn('hour_of_day',expr('hour(order_purchase_timestamp)'))
full_orders_df.select('order_purchase_timestamp','hour_of_day').show()

# Weekday vs Weekend Orders
full_orders_df = full_orders_df.withColumn('order_day_type',when(dayofweek('order_purchase_timestamp').isin(1,7),lit('Weekend')).otherwise(lit('Weekday')))
full_orders_df.select('order_purchase_timestamp','order_day_type').show()

spark.stop()