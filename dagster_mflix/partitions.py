from dagster import daily_partitioned_config, monthly_partitioned_config
from datetime import datetime

@daily_partitioned_config(start_date=datetime(2024, 1, 1))
def daily_partition_config(start: datetime, end: datetime):
    """Daily partitioned configuration"""
    return {
        "resources": {
            "mongodb_resource": {
                "config": {
                    "query_filter": {
                        "created_at": {
                            "$gte": start.isoformat(),
                            "$lt": end.isoformat()
                        }
                    }
                }
            }
        }
    }

@monthly_partitioned_config(start_date=datetime(2024, 1, 1))
def monthly_partition_config(start: datetime, end: datetime):
    """Monthly partitioned configuration for historical data"""
    return {
        "resources": {
            "mongodb_resource": {
                "config": {
                    "query_filter": {
                        "created_at": {
                            "$gte": start.isoformat(),
                            "$lt": end.isoformat()
                        }
                    }
                }
            }
        },
        "tags": {
            "partition_type": "monthly",
            "month": start.strftime("%Y-%m")
        }
    }