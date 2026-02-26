from pyspark import pipelines as dp
from config import CONFIG, get_full_table_name, read_sharepoint_source

finance_sources = [
    key for key in CONFIG["sources"]
    if key.startswith("finance_")
]

def create_bronze_table(source_key):

    @dp.table(
        name=get_full_table_name(source_key, "bronze"),
        comment=f"{source_key} data from SharePoint"
    )
    def table_function():
        return read_sharepoint_source(source_key, spark)

    return table_function


for src in finance_sources:
    create_bronze_table(src)