from dagster import asset, AssetExecutionContext, MetadataValue
import pandas as pd
from ..resources.mongodb_resouce import MongoDBResource
from ..resources.snowflake_resource import SnowflakeResource

@asset(
    description="Raw customer data extracted from MongoDB",
    metadata={
        "source": "MongoDB Atlas Sample Dataset",
        "collection": "sample_mflix"
    }
)
def raw_customer_data(context: AssetExecutionContext, mongodb_resource: MongoDBResource) -> pd.DataFrame:
    """Extract customer data from MongoDB sample dataset"""
    
    # Fetch data from the sample_mflix database customers collection
    df = mongodb_resource.fetch_collection_data(
        collection_name="users",
        limit=1000  # Limit for demo purposes
    )
    
    context.log.info(f"Extracted {len(df)} records from MongoDB")
    
    # Add metadata about the extraction
    context.add_output_metadata({
        "num_records": len(df),
        "columns": list(df.columns),
        "preview": MetadataValue.md(df.head().to_markdown())
    })
    
    return df

@asset(
    description="Raw movie data extracted from MongoDB",
    metadata={
        "source": "MongoDB Atlas Sample Dataset",
        "collection": "movies"
    }
)
def raw_movie_data(context: AssetExecutionContext, mongodb_resource: MongoDBResource) -> pd.DataFrame:
    """Extract movie data from MongoDB sample dataset"""
    
    df = mongodb_resource.fetch_collection_data(
        collection_name="movies",
        query={"year": {"$gte": 2000}},  # Movies from 2000 onwards
        limit=500
    )
    
    context.log.info(f"Extracted {len(df)} movie records from MongoDB")
    
    context.add_output_metadata({
        "num_records": len(df),
        "columns": list(df.columns),
        "date_range": f"Movies from 2000 onwards"
    })
    
    return df

@asset(
    deps=[raw_customer_data],
    description="Cleaned and transformed customer data"
)
def transformed_customer_data(context: AssetExecutionContext, raw_customer_data: pd.DataFrame) -> pd.DataFrame:
    """Transform and clean customer data"""
    
    df = raw_customer_data.copy()
    
    # Data transformations
    if 'email' in df.columns:
        df['email_domain'] = df['email'].str.split('@').str[1]
    
    # Handle missing values
    df = df.fillna('')
    
    # Add processing timestamp
    df['processed_at'] = pd.Timestamp.now()
    
    context.log.info(f"Transformed {len(df)} customer records")
    
    context.add_output_metadata({
        "num_records": len(df),
        "transformations_applied": ["email_domain_extraction", "null_handling", "timestamp_addition"]
    })
    
    return df

@asset(
    deps=[raw_movie_data],
    description="Cleaned and transformed movie data"
)
def transformed_movie_data(context: AssetExecutionContext, raw_movie_data: pd.DataFrame) -> pd.DataFrame:
    """Transform and clean movie data"""
    
    df = raw_movie_data.copy()
    
    # Extract genres into separate columns if it's a list
    if 'genres' in df.columns:
        # Convert genres list to string
        df['genres_str'] = df['genres'].apply(lambda x: ', '.join(x) if isinstance(x, list) else str(x))
    
    # Extract year if not present
    if 'year' not in df.columns and 'released' in df.columns:
        df['year'] = pd.to_datetime(df['released'], errors='coerce').dt.year
    
    # Handle missing values
    df = df.fillna('')
    
    # Add processing timestamp
    df['processed_at'] = pd.Timestamp.now()
    
    context.log.info(f"Transformed {len(df)} movie records")
    
    context.add_output_metadata({
        "num_records": len(df),
        "transformations_applied": ["genres_string_conversion", "year_extraction", "null_handling"]
    })
    
    return df

@asset(
    deps=[transformed_customer_data],
    description="Customer data loaded into Snowflake"
)
def snowflake_customers(
    context: AssetExecutionContext, 
    transformed_customer_data: pd.DataFrame,
    snowflake_resource: SnowflakeResource
) -> None:
    """Load customer data into Snowflake"""
    
    table_name = "CUSTOMERS"
    
    # Create table if not exists
    snowflake_resource.create_table_if_not_exists(table_name, transformed_customer_data)
    
    # Insert data
    result = snowflake_resource.insert_dataframe(table_name, transformed_customer_data, if_exists="append")
    
    context.log.info(f"Loaded {result.get('rows', 0)} customer records into Snowflake")
    
    context.add_output_metadata({
        "table_name": table_name,
        "rows_inserted": result.get('rows', 0),
        "chunks_processed": result.get('chunks', 0),
        "success": result.get('success', False)
    })

@asset(
    deps=[transformed_movie_data],
    description="Movie data loaded into Snowflake"
)
def snowflake_movies(
    context: AssetExecutionContext,
    transformed_movie_data: pd.DataFrame,
    snowflake_resource: SnowflakeResource
) -> None:
    """Load movie data into Snowflake"""
    
    table_name = "MOVIES"
    
    # Create table if not exists
    snowflake_resource.create_table_if_not_exists(table_name, transformed_movie_data)
    
    # Insert data
    result = snowflake_resource.insert_dataframe(table_name, transformed_movie_data, if_exists="append")
    
    context.log.info(f"Loaded {result.get('rows', 0)} movie records into Snowflake")
    
    context.add_output_metadata({
        "table_name": table_name,
        "rows_inserted": result.get('rows', 0),
        "chunks_processed": result.get('chunks', 0),
        "success": result.get('success', False)
    })