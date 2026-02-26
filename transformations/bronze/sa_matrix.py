from pyspark import pipelines as dp
from config import get_full_table_name, read_sharepoint_source

@dp.table(
    name=get_full_table_name("sa_matrix", "bronze"),
    comment="SA Matrix data from SharePoint"
)
def sa_matrix():
    return read_sharepoint_source("sa_matrix", spark)