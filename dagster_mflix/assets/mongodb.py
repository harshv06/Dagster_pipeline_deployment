from typing import Iterable, List, Optional
import dlt
from dagster import AssetExecutionContext, Definitions
from dagster_embedded_elt.dlt import DagsterDltResource, dlt_assets

# Define your DLT source, which is then passed to the decorator
@dlt.source
def get_mflix_source(
    connection_url: str = dlt.secrets.get("connection_url"),
    database: Optional[str] = dlt.config.value("database"),
    collection_names: Optional[List[str]] = dlt.config.value("collection_names"),
) -> Iterable[dlt.Resource]:
    # Yield a dlt.resource for each collection in collection_names
    if collection_names is not None:
        for collection in collection_names:
            yield dlt.resource(
                name=collection,
                loader=dlt.loaders.mongodb(
                    connection_url=connection_url,
                    database=database,
                    collection=collection
                )
            )

def get_dlt_pipeline():
    pipeline = dlt.pipeline(
        pipeline_name="local_mongo",
        destination="snowflake",
        dataset_name="mflix",
        credentials=dlt.secrets.get_secret("destination.snowflake.credentials")
    )
    return pipeline

@dlt_assets(
    dlt_source=get_mflix_source(),
    dlt_pipeline=get_dlt_pipeline(),
    name="mongodb_mflix",
    group_name="mongodb_group",
)
def dlt_mongodb_assets(context: AssetExecutionContext, dlt_resource: DagsterDltResource):
    yield from dlt_resource.run(context=context, write_disposition="merge")