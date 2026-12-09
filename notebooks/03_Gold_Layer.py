# Banking Customer 360 Project
# Gold Layer


from pyspark.sql import functions as F
print("Gold Layer")
customers_df = spark.table(
    "labuser18978785_1796827068.default.customers"
).dropDuplicates().dropna()

accounts_df = spark.table(
    "labuser18978785_1796827068.default.accounts"
).dropDuplicates().dropna()

loans_df = spark.table(
    "labuser18978785_1796827068.default.loans"
).dropDuplicates().dropna()

cases_df = spark.table(
    "labuser18978785_1796827068.default.cases"
).dropDuplicates().dropna()

customer360_df = (
    customers_df
    .join(accounts_df, "customer_id", "left")
    .join(loans_df, "customer_id", "left")
    .join(cases_df, "customer_id", "left")
)

customer360_df.show()

high_value_df = (
    customer360_df
    .orderBy(F.col("balance").desc())
)

high_value_df.show()

loan_status_df = (
    loans_df
    .groupBy("loan_status")
    .count()
)

loan_status_df.show()


case_status_df = (
    cases_df
    .groupBy("status")
    .count()
)

case_status_df.show()