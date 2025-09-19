from dagster import schedule, ScheduleEvaluationContext
from .jobs.etl_job import etl_job

@schedule(
    cron_schedule="0 2 * * *",  # Run daily at 2 AM
    job=etl_job,
    execution_timezone="UTC"
)
def daily_etl_schedule(context: ScheduleEvaluationContext):
    """Daily ETL schedule"""
    return {
        "tags": {
            "schedule": "daily",
            "environment": "production"
        }
    }

@schedule(
    cron_schedule="0 */6 * * *",  # Run every 6 hours
    job=etl_job,
    execution_timezone="UTC"
)
def incremental_etl_schedule(context: ScheduleEvaluationContext):
    """Incremental ETL schedule"""
    return {
        "tags": {
            "schedule": "incremental",
            "environment": "production"
        },
        "run_config": {
            "ops": {
                "extract_data": {
                    "config": {
                        "incremental": True,
                        "lookback_hours": 6
                    }
                }
            }
        }
    }