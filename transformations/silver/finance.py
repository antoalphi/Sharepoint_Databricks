from pyspark import pipelines as dp
from config import (
    CONFIG,
    get_full_table_name,
    apply_silver_transformations
)

finance_silver_keys = [
    key for key in CONFIG["silver_rules"]
    if key.startswith("finance_")
]

def create_silver_table(silver_key):

    @dp.table(
        name=get_full_table_name(silver_key, "silver"),
        comment=f"{silver_key} unified silver table"
    )
    def table_function():
        return apply_silver_transformations(silver_key, spark)

    return table_function


for key in finance_silver_keys:
    create_silver_table(key)