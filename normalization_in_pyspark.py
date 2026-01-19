import os, sys
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import pandas as pd

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
spark = SparkSession.builder \
    .master("local[*]") \
    .appName("MyAppName") \
    .getOrCreate()


#let's read the data first (csv)
raw_data = spark.read.option("header","true").\
     csv("C:\\Users\\kashu\\Downloads\\sales-order.csv")

#According to 1Nf each column should have only one value being represented
#but's it is not satisfying that rule, so now we try to satisfy that

to_be_splitted_cols = ["QUANTITY","ITEM_PRICE","PRODUCT_CODE","PRODUCT_NAME","PRODUCT_PRICE"]
df_split = raw_data.select("*", *[F.split(F.col(c), ",").alias(c + "_arr") for c in to_be_splitted_cols])

# Zip arrays and explode once
df_1nf = df_split.select(
    "*",
    F.explode(F.arrays_zip("QUANTITY_arr", "ITEM_PRICE_arr","PRODUCT_CODE_arr","PRODUCT_NAME_arr","PRODUCT_PRICE_arr")).alias("items")
).select(
    "*",
    F.col("items.QUANTITY_arr").alias("QUANTITY_exp"),
    F.col("items.ITEM_PRICE_arr").alias("ITEM_PRICE_exp"),
    F.col("items.PRODUCT_CODE_arr").alias("PRODUCT_CODE_exp"),
    F.col("items.PRODUCT_NAME_arr").alias("PRODUCT_NAME_exp"),
    F.col("items.PRODUCT_PRICE_arr").alias("PRODUCT_PRICE_exp")
).drop("QUANTITY_arr", "ITEM_PRICE_arr", "PRODUCT_CODE_arr","PRODUCT_NAME_arr","PRODUCT_PRICE_arr","items","QUANTITY",
       "ITEM_PRICE","PRODUCT_CODE","PRODUCT_NAME","PRODUCT_PRICE").\
    withColumnRenamed("QUANTITY_exp","QUANTITY").\
    withColumnRenamed("ITEM_PRICE_exp","ITEM_PRICE").\
    withColumnRenamed("PRODUCT_CODE_exp","PRODUCT_CODE").\
    withColumnRenamed("PRODUCT_NAME_exp","PRODUCT_NAME").\
    withColumnRenamed("PRODUCT_PRICE_exp","PRODUCT_PRICE")

# Convert PySpark DF to Pandas (collects to driver)
# pdf_1nf = df_1nf.toPandas()
# pdf_1nf.to_excel("Normalized_sales_dataset.xlsx", index=False, sheet_name="1NF")



#Now let's go to level 2 where it satisfies 2NF
#Some non-key attributes are only partially depedent --> so now we split them into separate tables
#and also they should have primary key and should be related to each other via foriegn key
#P.S. Order_number and product_code are candidate keys

#usiing monotoically increasing id to create a PK
orders_df = df_1nf.select(["ORDER_NUMBER","QUANTITY","ITEM_PRICE","TOTAL_COST","ORDER_DATE","STATUS",
                           "SALES_CONTACT_LASTNAME","SALES_CONTACT_FIRSTNAME","DEAL_SIZE"]).\
            withColumn("ORDER_ID_PK",F.monotonically_increasing_id())

#we have dropped the duplicates by trimming columns as well
product_df = df_1nf.select(["PRODUCT_CODE","PRODUCT_NAME","PRODUCT_PRICE"]).\
                    withColumn("PRODUCT_NAME", F.trim(F.col("PRODUCT_NAME"))).\
                    withColumn("PRODUCT_CODE", F.trim(F.col("PRODUCT_CODE"))).\
                    distinct()


#addressed some null issues, trimmed columns and created PK for the same
df_filled = df_1nf.fillna({"ADDRESSLINE2": " ","STATE": " ","POSTALCODE":" "})
customer_df = df_filled.select(["CUSTOMER_NAME","PHONE","ADDRESSLINE1","ADDRESSLINE2",
                             "CITY","STATE","POSTALCODE","COUNTRY","TERRITORY"]).\
              withColumn("CUSTOMER_NAME", F.trim(F.col("CUSTOMER_NAME"))).distinct().\
              withColumn("CUSTOMER_ID_PK",F.concat(F.lit("C"),F.lit("_"),F.monotonically_increasing_id()))


#create a new table which has info on relationship between these tables
relationship_table_df = df_1nf.join(orders_df,"ORDER_NUMBER").\
       join(customer_df,"CUSTOMER_NAME").distinct().\
       select(["ORDER_ID_PK","PRODUCT_CODE","CUSTOMER_ID_PK"]).distinct()

orders_df_pd = orders_df.toPandas()
product_df_pd = product_df.toPandas()
customer_df_pd = customer_df.toPandas()
relationship_table_df_pd = relationship_table_df.toPandas()

# orders_df_pd.to_excel("Normalized_sales_dataset.xlsx", index=False, sheet_name="2NF")

#rule 3NF, tables should not have transitive dependencies, but in orders_df, we do have that
sales_df = orders_df.select(["SALES_CONTACT_LASTNAME","SALES_CONTACT_FIRSTNAME","ORDER_NUMBER"]).\
                    withColumn("SALES_CONTACT_LASTNAME", F.trim(F.col("SALES_CONTACT_LASTNAME"))). \
                    withColumn("SALES_CONTACT_FIRSTNAME", F.trim(F.col("SALES_CONTACT_FIRSTNAME"))).\
                    withColumn("EMPLOYEE_ID",F.concat(F.lit("EMP"),F.lit("_"),F.monotonically_increasing_id())).distinct()



# we put it back inside the relationship table
relationship_table_df = orders_df.join(sales_df,"ORDER_NUMBER").\
                        join(relationship_table_df,"ORDER_ID_PK").\
       select(["ORDER_ID_PK","PRODUCT_CODE","CUSTOMER_ID_PK","EMPLOYEE_ID"]).distinct()

orders_df = orders_df.select(["ORDER_NUMBER","QUANTITY","ITEM_PRICE",
                              "TOTAL_COST","ORDER_DATE","STATUS"]).distinct()
sales_df = sales_df.select(["SALES_CONTACT_LASTNAME","SALES_CONTACT_FIRSTNAME"]).distinct()
