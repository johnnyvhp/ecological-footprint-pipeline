import os
import snowflake.connector
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.backends import default_backend

from config import (
    SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PRIVATE_KEY_PATH,
    SNOWFLAKE_WAREHOUSE, SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA, SNOWFLAKE_ROLE,
    STORAGE_MODE, S3_BUCKET, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY,
    PROCESSED_DIR
)

DDL_DIR = os.path.join(os.path.dirname(__file__), "..", "ddl")


def _load_private_key():
    with open(SNOWFLAKE_PRIVATE_KEY_PATH, "rb") as f:
        private_key = serialization.load_pem_private_key(
            f.read(), password=None, backend=default_backend()
        )
    return private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption()
    )


def _get_admin_connection():
    return snowflake.connector.connect(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        private_key=_load_private_key(),
        warehouse=SNOWFLAKE_WAREHOUSE,
        role=SNOWFLAKE_ROLE,
    )


def get_connection():
    return snowflake.connector.connect(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        private_key=_load_private_key(),
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DATABASE,
        schema=SNOWFLAKE_SCHEMA,
        role=SNOWFLAKE_ROLE,
    )


def run_setup_ddl():
    sql_files = sorted(f for f in os.listdir(DDL_DIR) if f.endswith(".sql"))
    with _get_admin_connection() as conn:
        cursor = conn.cursor()
        for filename in sql_files:
            with open(os.path.join(DDL_DIR, filename)) as f:
                cursor.execute(f.read())
            print(f"Executed {filename}")
    print("Snowflake setup complete.")


def run_ddl_file(filename):
    with open(os.path.join(DDL_DIR, filename)) as f:
        sql = f.read()
    with get_connection() as conn:
        conn.cursor().execute(sql)
    print(f"Executed {filename}")


def _load_from_local(filename, table_name, conn):
    local_path = os.path.abspath(os.path.join(PROCESSED_DIR, filename))
    cursor = conn.cursor()
    # Upload the CSV to the table's internal stage and COPY INTO directly.
    # This lets Snowflake parse the decimal strings from the CSV into NUMBER
    # without any Python float64 conversion, preserving exact precision.
    cursor.execute(
        f"PUT 'file://{local_path}' @%{table_name.upper()} "
        f"AUTO_COMPRESS=FALSE OVERWRITE=TRUE"
    )
    cursor.fetchall()
    cursor.execute(f"""
        COPY INTO {table_name.upper()}
        FROM @%{table_name.upper()}/{filename}
        FILE_FORMAT = (
            TYPE = 'CSV'
            FIELD_OPTIONALLY_ENCLOSED_BY = '"'
            SKIP_HEADER = 1
        )
        PURGE = TRUE
    """)
    results = cursor.fetchall()
    return sum(row[3] for row in results) if results else 0


def _load_from_s3(filename, table_name, conn):
    s3_path = f"s3://{S3_BUCKET}/processed/{filename}"
    sql = f"""
        COPY INTO {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{table_name.upper()}
        FROM '{s3_path}'
        CREDENTIALS = (AWS_KEY_ID='{AWS_ACCESS_KEY_ID}' AWS_SECRET_KEY='{AWS_SECRET_ACCESS_KEY}')
        FILE_FORMAT = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1)
    """
    cursor = conn.cursor()
    cursor.execute(sql)
    return cursor.rowcount


def load_batch_to_snowflake(filenames, table_name):
    total = 0
    with get_connection() as conn:
        for filename in filenames:
            if STORAGE_MODE == "local":
                nrows = _load_from_local(filename, table_name, conn)
            else:
                nrows = _load_from_s3(filename, table_name, conn)
            print(f"Loaded {nrows} rows from {filename} into {table_name.upper()}")
            total += nrows
    return total
