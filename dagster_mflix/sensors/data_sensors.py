from dagster import sensor, SensorEvaluationContext, RunRequest, SkipReason
from ..jobs.etl_job import etl_job
import os

@sensor(
    job=etl_job,
    minimum_interval_seconds=3600  # Run at most once per hour
)
def mongodb_data_sensor(context: SensorEvaluationContext):
    """Sensor to trigger ETL job based on data availability"""
    
    # In a real scenario, you might check for new data, file triggers, etc.
    # For demo, we'll run based on a simple schedule or external trigger
    
    should_run = os.getenv("TRIGGER_ETL", "false").lower() == "true"
    
    if should_run:
        context.log.info("Triggering ETL job due to sensor condition")
        return RunRequest(
            run_key=f"mongodb_etl_{context.cursor}",
            tags={"source": "mongodb_sensor"}
        )
    else:
        return SkipReason("No trigger condition met")