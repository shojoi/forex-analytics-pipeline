from dagster import Definitions
from data_orchestration.assets.dbt_assets import forex_dbt_assets, dbt_warehouse_resource
from data_orchestration.assets.airbyte_assets import airbyte_assets
from data_orchestration.assets.data_freshness_asset import data_freshness_tracker
from data_orchestration.assets.currency_beacon_extraction_asset import (
    currency_beacon_raw_extraction,
    verify_postgres_raw_data
)

from data_orchestration.jobs.forex_pipeline_job import (
    forex_pipeline_job,
    extraction_job,
    dbt_only_job,
    airbyte_only_job,
    freshness_only_job
)

from data_orchestration.schedules.schedules import (
    daily_extraction_schedule,
    forex_daily_dbt_schedule
)

from data_orchestration.sensors.airbyte_sensor import airbyte_sync_sensor


# -----------------------------
# Resource Definitions
# -----------------------------
resources = {
    "dbt_warehouse_resource": dbt_warehouse_resource,
}


# -----------------------------
# Dagster Definitions (MAIN ENTRY)
# -----------------------------
defs = Definitions(
    assets=[
        # Step 1: Python extractor (API → PostgreSQL)
        currency_beacon_raw_extraction,
        verify_postgres_raw_data,
        
        # Step 2: Airbyte sync (PostgreSQL → Snowflake)
        airbyte_assets,
        
        # Step 3: DBT transforms raw data into dimensional model
        forex_dbt_assets,
        
        # Step 4: Data freshness tracker for Preset
        data_freshness_tracker,
    ],
    jobs=[
        forex_pipeline_job,      # Complete pipeline (all steps)
        extraction_job,          # Python extraction only
        airbyte_only_job,        # Airbyte sync only
        dbt_only_job,            # DBT only
        freshness_only_job,      # Freshness only
    ],
    schedules=[
        daily_extraction_schedule,  # Daily at 2 AM (runs extraction)
        forex_daily_dbt_schedule,   # Backup: Daily at 1 AM (dbt only)
    ],
    sensors=[
        airbyte_sync_sensor,        # Triggers dbt when Airbyte completes
    ],
    resources=resources,
)