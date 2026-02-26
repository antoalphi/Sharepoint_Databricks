# config.py

from pyspark.sql.functions import lit, current_timestamp
from functools import reduce
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, col

# ==========================================================
# CONFIGURATION
# ==========================================================

CONFIG = {

    # =============================
    # Unity Catalog
    # =============================
    "unity_catalog": {
        "catalog": "demo_sharepoint",
        "schemas": {
            "bronze": "bronze",
            "silver": "silver",
            "gold": "gold"
        }
    },

    # =============================
    # Table Names
    # =============================
    "tables": {
        # Bronze
        "sa_matrix": "sa_matrix",
        "finance_invoices": "finance_invoices",
        "finance_payments": "finance_payments",
        "hr_employees": "hr_employees",
        "hr_operations": "hr_operations",
        "sales_india": "sales_india",
        "sales_nordic_region": "sales_nordic_region",
        "sales_usa": "sales_usa",

        # Silver
        "finance_unified": "finance_unified",
        "hr_unified": "hr_unified",
        "sales_unified": "sales_unified"
    },

    # =============================
    # SharePoint Connection
    # =============================
    "connection": {
        "name": "sharepoint_connection",
        "base_url": "https://diggibyte.sharepoint.com/sites/data-platform/Shared%20Documents"
    },

    # =============================
    # File Formats
    # =============================
    "file_formats": {
        "excel": {
            "format": "excel",
            "options": {
                "header": True,
                "inferSchema": True
            }
        },
        "csv": {
            "format": "csv",
            "options": {
                "header": True,
                "inferSchema": True
            }
        }
    },

    # =============================
    # Source Definitions
    # =============================
    "sources": {
        "sa_matrix": {
            "path": "",
            "file_name": "SA_Matrix_V2.xlsx",
            "format": "excel"
        },

        "finance_invoices": {
            "path": "Finance/Invoices",
            "file_name": "*.xlsx",
            "format": "excel"
        },
        "finance_payments": {
            "path": "Finance/Payments",
            "file_name": "*.xlsx",
            "format": "excel"
        },

        "hr_employees": {
            "path": "HR/Employees",
            "file_name": "*.xlsx",
            "format": "excel"
        },
        "hr_operations": {
            "path": "HR/Operations",
            "file_name": "*.xlsx",
            "format": "excel"
        },

        "sales_india": {
            "path": "Sales/India",
            "file_name": "*.xlsx",
            "format": "excel"
        },
        "sales_nordic_region": {
            "path": "Sales/Nordic_Region",
            "file_name": "*.xlsx",
            "format": "excel"
        },
        "sales_usa": {
            "path": "Sales/USA",
            "file_name": "*.xlsx",
            "format": "excel"
        }
    },

    # =============================
    # Metadata
    # =============================
    "metadata": {
        "source_system": "SharePoint"
    },

    # =============================
    # Silver Rules
    # =============================
    "silver_rules": {

        "finance_unified": {
            "bronze_tables": [
                "finance_invoices",
                "finance_payments"
            ],
            "deduplicate_on": ["_c0"],
            "drop_nulls_on": ["_c0"]
        },

        "hr_unified": {
            "bronze_tables": [
                "hr_employees",
                "hr_operations"
            ],
            "deduplicate_on": ["_c0"],
            "drop_nulls_on": ["_c0"]
        },

        "sales_unified": {
            "bronze_tables": [
                "sales_india",
                "sales_nordic_region",
                "sales_usa"
            ],
            "deduplicate_on": ["_c0"],
            "drop_nulls_on": ["_c0"]
        }
    }
}

# ==========================================================
# HELPERS
# ==========================================================

def get_table_name(table_key: str) -> str:
    return CONFIG["tables"].get(table_key, table_key)


def get_full_table_name(table_key: str, layer: str) -> str:
    catalog = CONFIG["unity_catalog"]["catalog"]
    schema = CONFIG["unity_catalog"]["schemas"][layer]
    table = get_table_name(table_key)
    return f"{catalog}.{schema}.{table}"


def build_sharepoint_url(path: str = "", file_name: str = "") -> str:
    base_url = CONFIG["connection"]["base_url"]

    if path:
        base_url = f"{base_url}/{path}"
    if file_name:
        base_url = f"{base_url}/{file_name}"

    return base_url.replace(" ", "%20")


def get_file_format_options(format_type: str) -> dict:
    return CONFIG["file_formats"].get(format_type, CONFIG["file_formats"]["excel"])


# ==========================================================
# GENERIC SHAREPOINT READER (BRONZE)
# ==========================================================

def read_sharepoint_source(source_key: str, spark):
    source_config = CONFIG["sources"][source_key]
    format_config = get_file_format_options(source_config["format"])

    url = build_sharepoint_url(
        source_config["path"],
        source_config["file_name"]
    )

    reader = (
        spark.read
        .format(format_config["format"])
        .option("databricks.connection", CONFIG["connection"]["name"])
    )

    for k, v in format_config["options"].items():
        reader = reader.option(k, v)

    return (
        reader.load(url)
        .withColumn("_source_system", lit(CONFIG["metadata"]["source_system"]))
        .withColumn("_ingestion_timestamp", current_timestamp())
        .withColumn("_source_folder", lit(source_config["path"] or "root"))
        .withColumn("_source_file", lit(source_config["file_name"]))
    )


# ==========================================================
# GENERIC SILVER TRANSFORMATION
# ==========================================================

def apply_silver_transformations(silver_key: str, spark):

    rule = CONFIG["silver_rules"][silver_key]

    # Read all bronze tables
    bronze_dfs = [
        spark.read.table(get_full_table_name(tbl, "bronze"))
        for tbl in rule["bronze_tables"]
    ]

    df = reduce(lambda d1, d2: d1.unionByName(d2, True), bronze_dfs)

    # Drop null primary keys
    if rule.get("drop_nulls_on"):
        df = df.dropna(subset=rule["drop_nulls_on"])

    # Deduplicate
    if rule.get("deduplicate_on"):
        window_spec = Window.partitionBy(
            *rule["deduplicate_on"]
        ).orderBy(col("_ingestion_timestamp").desc())

        df = (
            df.withColumn("_rn", row_number().over(window_spec))
              .filter(col("_rn") == 1)
              .drop("_rn")
        )

    return df