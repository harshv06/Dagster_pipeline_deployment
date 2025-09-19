from dagster import Definitions, load_assets_from_modules
from .assets import data_assets
from .resources.mongodb_resouce import MongoDBResource
from .resources.snowflake_resource import SnowflakeResource
from .jobs.etl_job import etl_job
from .sensors.data_sensors import mongodb_data_sensor
from dotenv import load_dotenv
import os

# Load environment variables from .env
load_dotenv()

# Load environment variables
MONGO_CONN_STR = os.getenv("MONGODB_CONNECTION_STRING", "")
SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT", "")
SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER", "")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD", "")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "")
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "")
SNOWFLAKE_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA", "")

print("-" * 50, MONGO_CONN_STR)

# Load assets
all_assets = load_assets_from_modules([data_assets])

# Resources definition
resources = {
    "mongodb_resource": MongoDBResource(
        connection_string=MONGO_CONN_STR,
        database_name="sample_mflix"
    ),
    "snowflake_resource": SnowflakeResource(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DATABASE,
        snowflake_schema=SNOWFLAKE_SCHEMA,  # Changed from 'schema' to 'snowflake_schema'
    ),
}

# Dagster Definitions
defs = Definitions(
    assets=all_assets,
    resources=resources,
    jobs=[etl_job],
    sensors=[mongodb_data_sensor],
)