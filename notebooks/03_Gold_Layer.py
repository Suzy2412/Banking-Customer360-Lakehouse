# Banking Customer 360 Project
# Gold Layer


from pyspark.sql import functions as F
from pyspark.sql.window import Window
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



window_spec = Window.orderBy(
    F.col("balance").cast("double").desc()
)

high_value_ranked_df = (
    customer360_df
    .withColumn(
        "customer_rank",
        F.row_number().over(window_spec)
    )
)

high_value_ranked_df.show()

loan_status_df = (
    loans_df
    .groupBy("loan_status")
    .count()
)

loan_status_df.show()
loan_amount_df = (
    loans_df
    .groupBy("loan_type")
    .agg(
        F.sum("loan_amount").alias("total_loan_amount")
    )
)

loan_amount_df.show()


case_status_df = (
    cases_df
    .groupBy("status")
    .count()
    .orderBy("count", ascending=False)
)

case_status_df.show()