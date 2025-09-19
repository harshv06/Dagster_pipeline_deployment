from dagster import job, op, OpExecutionContext
from ..assets.data_assets import (
    raw_customer_data,
    raw_movie_data, 
    transformed_customer_data,
    transformed_movie_data,
    snowflake_customers,
    snowflake_movies
)

@job(
    description="ETL job to extract data from MongoDB and load into Snowflake",
    tags={"team": "data-engineering", "env": "production"}
)
def etl_job():
    """Complete ETL pipeline from MongoDB to Snowflake"""
    
    # Extract raw data
    customers = raw_customer_data()
    movies = raw_movie_data()
    
    # Transform data
    transformed_customers = transformed_customer_data(customers)
    transformed_movies = transformed_movie_data(movies)
    
    # Load to Snowflake
    snowflake_customers(transformed_customers)
    snowflake_movies(transformed_movies)