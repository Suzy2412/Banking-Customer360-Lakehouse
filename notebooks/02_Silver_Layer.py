# Banking Customer 360 Project
# Silver Layer


from pyspark.sql import functions as F

print("Silver Layer")

customers_df = spark.table(
    "labuser18978785_1796827068.default.customers"
)

accounts_df = spark.table(
    "labuser18978785_1796827068.default.accounts"
)

loans_df = spark.table(
    "labuser18978785_1796827068.default.loans"
)

cases_df = spark.table(
    "labuser18978785_1796827068.default.cases"
)

customers_clean_df = (
    customers_df
    .dropDuplicates()
    .dropna()
)

accounts_clean_df = (
    accounts_df
    .dropDuplicates()
    .dropna()
)

loans_clean_df = (
    loans_df
    .dropDuplicates()
    .dropna()
)

cases_clean_df = (
    cases_df
    .dropDuplicates()
    .dropna()
)

print("Customers:", customers_clean_df.count())
print("Accounts:", accounts_clean_df.count())
print("Loans:", loans_clean_df.count())
print("Cases:", cases_clean_df.count())

print("Silver Layer Completed Successfully")