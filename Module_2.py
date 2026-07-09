from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.ml.feature import Imputer
spark = SparkSession.builder \
    .appName("MyApp") \
    .getOrCreate()
path = 'olist_files'
customers_df = spark.read.csv(path + '/olist_customers_dataset.csv', header=True, inferSchema=True);
orders_df = spark.read.csv(path + '/olist_orders_dataset.csv', header=True, inferSchema=True)
order_items_df = spark.read.csv(path + '/olist_order_items_dataset.csv', header=True, inferSchema=True)
payments_df = spark.read.csv(path + '/olist_order_payments_dataset.csv', header=True, inferSchema=True)
# reviews_df = spark.read.csv(path + '/olist_order_reviews_dataset.csv', header=True, inferSchema=True)
products_df = spark.read.csv(path + '/olist_products_dataset.csv', header=True, inferSchema=True)
# sellers_df = spark.read.csv(path + '/olist_sellers_dataset.csv', header=True, inferSchema=True)
# geolocation_df = spark.read.csv(path + '/olist_geolocation_dataset.csv', header=True, inferSchema=True)
# category_translations_df = spark.read.csv(path + '/product_category_name_translation.csv', header=True, inferSchema=True)

# def missing_values(df,df_name):
#     print(f"Missing values in {df_name}:")
#     df.select([count(when(col(c).isNull(),1)).alias(c) for c in df.columns]).show()

# missing_values(customers_df, "customers_df")
# missing_values(orders_df, "orders_df")
# missing_values(order_items_df, "order_items_df")
# missing_values(payments_df, "payments_df")
# missing_values(reviews_df, "reviews_df")
# missing_values(products_df, "products_df")
# missing_values(sellers_df, "sellers_df")
# missing_values(geolocation_df, "geolocation_df")
# missing_values(category_translations_df, "category_translations_df")
orders_df_cleaned = orders_df.na.drop(subset=["order_id","customer_id", "order_status"])
orders_df_cleaned = orders_df_cleaned.fillna({"order_delivered_customer_date": "9999-12-31"})
orders_df_cleaned.show()

payments_df_with_null = payments_df.withColumn('payment_value', when(col('payment_value')!= 99.33,col('payment_value')).otherwise(lit(None)))
payments_df_with_null.show()

imputer = Imputer(inputCols=['payment_value'],outputCols=['payment_value_imputed']).setStrategy("median")
payments_df_cleaned = imputer.fit(payments_df_with_null).transform(payments_df_with_null)
payments_df_cleaned.show()


def print_schema(df,df_name):
    print(f"Schema of {df_name}:")
    df.printSchema()

print_schema(orders_df,'orders')
orders_df_cleaned = orders_df_cleaned.withColumn('order_purchase_timestamp',to_date(col('order_purchase_timestamp')))
orders_df_cleaned.show()
payments_df_cleaned = payments_df_cleaned.withColumn('payment_type',when(col('payment_type')=='boleto','Bank Transfer')
                                                     .when(col('payment_type')=='credit_card','Credit Card')
                                                     .when(col('payment_type')=='debit_card','Debit Card').otherwise('other'));
payments_df_cleaned.show()
customers_df_cleaned = customers_df.withColumn('customer_zip_code_prefix',col('customer_zip_code_prefix').cast('string'))
customers_df_cleaned.printSchema()
customers_df_cleaned = customers_df_cleaned.dropDuplicates(['customer_id'])
orders_with_details = orders_df_cleaned.join(order_items_df,'order_id','left')\
.join(payments_df_cleaned,'order_id','left')\
.join(customers_df_cleaned,'customer_id','left')
orders_with_details.show(5)

order_with_total_value = orders_with_details.groupBy('order_id')\
.agg(sum('payment_value').alias('total_payment_value'))
order_with_total_value.show()

quantiles = order_items_df.approxQuantile("price", [0.01, 0.99], 0.0)
low_cutoff,high_cutoff = quantiles[0], quantiles[1]
print(low_cutoff,high_cutoff)


order_item_df_cleaned = order_items_df.filter((col('price') >= low_cutoff) & (col('price') <= high_cutoff))

payments_df_cleaned.select('payment_installments').summary().show()
products_df.show(5)

product_df_cleaned = products_df.withColumn('product_size_category',when(col('product_weight_g') <500, 'Small').when(col('product_weight_g').between(500, 2000), 'Medium')
                                                     .otherwise('Large'))
product_df_cleaned.show()
orders_with_details.write.mode('overwrite').parquet('olist_proc/order_with_details.parquet')

orders_with_details.printSchema()
product_df_cleaned.write.mode('overwrite').parquet('olist_proc/product_df_cleaned.parquet')
product_df_cleaned.printSchema()
spark.stop()