from dagster import ScheduleDefinition, AssetSelection
from data_orchestration.jobs.forex_pipeline_job import extraction_job

# Daily extraction schedule - kicks off the pipeline
daily_extraction_schedule = ScheduleDefinition(
    name="daily_currency_beacon_extraction",
    job=extraction_job,
    cron_schedule="0 2 * * *",  # Daily at 2 AM
    description="Extracts forex data from Currency Beacon API to PostgreSQL daily at 2 AM"
)

# DBT-only schedule (backup/manual trigger)
forex_daily_dbt_schedule = ScheduleDefinition(
    name="daily_forex_transformation",
    target=AssetSelection.groups("default"),
    cron_schedule="0 1 * * *",  # Daily at 1 AM
    description="Runs only dbt transformations daily (backup schedule)"
)
