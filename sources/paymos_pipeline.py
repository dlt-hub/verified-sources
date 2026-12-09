"""Example dlt pipeline loading Paymos invoices, payment channels, and deposits into DuckDB."""

import dlt
from paymos import paymos_source


def load_paymos_data() -> None:
    """Run a Paymos pipeline loading invoices, payment channels, and deposits."""
    pipeline = dlt.pipeline(
        pipeline_name="paymos_pipeline",
        destination="duckdb",
        dataset_name="paymos_data",
    )
    source = paymos_source()
    load_info = pipeline.run(source)
    print(load_info)


if __name__ == "__main__":
    load_paymos_data()
