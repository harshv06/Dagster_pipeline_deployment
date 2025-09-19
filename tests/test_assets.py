import pytest
import pandas as pd
from unittest.mock import Mock, patch
from dagster import build_asset_context
from dagster_project.assets.data_assets import (
    raw_customer_data,
    raw_movie_data,
    transformed_customer_data,
    transformed_movie_data
)

class TestAssets:
    
    def test_raw_customer_data(self):
        """Test customer data extraction"""
        # Mock MongoDB resource
        mock_mongodb = Mock()
        mock_df = pd.DataFrame([
            {"_id": "123", "name": "John Doe", "email": "john@email.com"},
            {"_id": "456", "name": "Jane Smith", "email": "jane@email.com"}
        ])
        mock_mongodb.fetch_collection_data.return_value = mock_df
        
        context = build_asset_context()
        result = raw_customer_data(context, mock_mongodb)
        
        assert len(result) == 2
        assert "name" in result.columns
        assert "email" in result.columns
    
    def test_transformed_customer_data(self):
        """Test customer data transformation"""
        # Input data
        input_df = pd.DataFrame([
            {"name": "John Doe", "email": "john@gmail.com"},
            {"name": "Jane Smith", "email": "jane@yahoo.com"}
        ])
        
        context = build_asset_context()
        result = transformed_customer_data(context, input_df)
        
        assert len(result) == 2
        assert "email_domain" in result.columns
        assert "processed_at" in result.columns
        assert result["email_domain"].iloc[0] == "gmail.com"
        assert result["email_domain"].iloc[1] == "yahoo.com"
    
    def test_raw_movie_data(self):
        """Test movie data extraction"""
        mock_mongodb = Mock()
        mock_df = pd.DataFrame([
            {"title": "The Matrix", "year": 1999, "genres": ["Action", "Sci-Fi"]},
            {"title": "Inception", "year": 2010, "genres": ["Action", "Thriller"]}
        ])
        mock_mongodb.fetch_collection_data.return_value = mock_df
        
        context = build_asset_context()
        result = raw_movie_data(context, mock_mongodb)
        
        assert len(result) == 2
        assert "title" in result.columns
        assert "year" in result.columns
    
    def test_transformed_movie_data(self):
        """Test movie data transformation"""
        input_df = pd.DataFrame([
            {"title": "The Matrix", "year": 1999, "genres": ["Action", "Sci-Fi"]},
            {"title": "Inception", "year": 2010, "genres": ["Action", "Thriller"]}
        ])
        
        context = build_asset_context()
        result = transformed_movie_data(context, input_df)
        
        assert len(result) == 2
        assert "genres_str" in result.columns
        assert "processed_at" in result.columns
        assert "Action, Sci-Fi" in result["genres_str"].values