from dagster import ConfigurableResource
from pymongo import MongoClient
import pandas as pd
from typing import Dict,Any,List
import os

class MongoDBResource(ConfigurableResource):
    connection_string:str
    database_name:str

    def get_client(self) -> MongoClient:
        """Create and return MongoDB client"""
        return MongoClient(self.connection_string)

    def fetch_collection_data(self, collection_name: str, query: Dict[str, Any] = None, limit: int = None) -> pd.DataFrame:
        """Fetch data from MongoDB collection and return as DataFrame"""
        client = self.get_client()
        try:
            db = client[self.database_name]
            collection = db[collection_name]
            
            cursor = collection.find(query or {})
            if limit:
                cursor = cursor.limit(limit)
                
            data = list(cursor)
            print("Data: ",data)
            if data:
                # Convert ObjectId to string for JSON serialization
                for doc in data:
                    if '_id' in doc:
                        doc['_id'] = str(doc['_id'])
                
                return pd.DataFrame(data)
            else:
                return pd.DataFrame()
                
        finally:
            client.close()
            
            
    def get_collection_count(self, collection_name: str) -> int:
        """Get document count for a collection"""
        client = self.get_client()
        try:
            db = client[self.database_name]
            collection = db[collection_name]
            return collection.count_documents({})
        finally:
            client.close()