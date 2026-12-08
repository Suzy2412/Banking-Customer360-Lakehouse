# Banking Customer 360 Project
# Bronze Layer

from pyspark.sql import functions as F

print("Bronze Layer")

customers_df = spark.table("labuser18978785_1796741115.default.customers")

accounts_df = spark.table("labuser18978785_1796741115.default.accounts")

loans_df = spark.table("labuser18978785_1796741115.default.loans")

cases_df = spark.table("labuser18978785_1796741115.default.cases")



customers_df.printSchema()

accounts_df.printSchema()

loans_df.printSchema()

cases_df.printSchema()

print("Customers:", customers_df.count())

print("Accounts:", accounts_df.count())

print("Loans:", loans_df.count())

print("Cases:", cases_df.count())

