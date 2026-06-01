import time
from dagster import asset, MaterializeResult, MetadataValue

from extractor import create_session, fetch_types, fetch_year
from transformer import transform_types, transform_footprint
from loader import load
from snowflake_loader import run_setup_ddl, load_batch_to_snowflake, run_ddl_file


@asset
def setup_snowflake():
    run_setup_ddl()

    return MaterializeResult(
        metadata={"status": MetadataValue.text("Database, schema and tables verified.")}
    )


@asset(deps=[setup_snowflake])
def record_types():
    session = create_session()
    raw = fetch_types(session)
    df = transform_types(raw)
    load(df, "types.csv")

    return MaterializeResult(
        metadata={
            "row_count": MetadataValue.int(len(df)),
            "columns": MetadataValue.md(
                "\n".join([f"- `{col}`: {dtype}" for col, dtype in df.dtypes.items()])
            ),
            "sample": MetadataValue.json(df.head(3).astype(str).to_dict(orient="records")),
        }
    )


@asset(deps=[setup_snowflake])
def footprint_data():
    session = create_session()
    total_rows = 0
    last_df = None

    for year in range(1961, 2025):
        raw = fetch_year(session, year)
        df = transform_footprint(raw)
        load(df, f"footprint_{year}.csv")
        total_rows += len(df)
        last_df = df
        time.sleep(0.3)

    return MaterializeResult(
        metadata={
            "total_rows": MetadataValue.int(total_rows),
            "years_processed": MetadataValue.int(2024 - 1961 + 1),
            "columns": MetadataValue.md(
                "\n".join([f"- `{col}`: {dtype}" for col, dtype in last_df.dtypes.items()])
            ),
            "sample (2024)": MetadataValue.json(last_df.head(3).astype(str).to_dict(orient="records")),
        }
    )


@asset(deps=[record_types])
def snowflake_record_types():
    nrows = load_batch_to_snowflake(["types.csv"], "RECORD_TYPES")

    return MaterializeResult(
        metadata={"rows_loaded": MetadataValue.int(nrows)}
    )


@asset(deps=[footprint_data])
def snowflake_footprint_data():
    filenames = [f"footprint_{year}.csv" for year in range(1961, 2025)]
    total_rows = load_batch_to_snowflake(filenames, "FACT_FOOTPRINT")

    return MaterializeResult(
        metadata={
            "total_rows_loaded": MetadataValue.int(total_rows),
            "table": MetadataValue.text("FACT_FOOTPRINT"),
        }
    )


@asset(deps=[snowflake_footprint_data, snowflake_record_types])
def vw_fact_footprint():
    run_ddl_file("05_vw_fact_footprint.sql")

    return MaterializeResult(
        metadata={"view": MetadataValue.text("DATAENG.STAGING.VW_FACT_FOOTPRINT")}
    )
