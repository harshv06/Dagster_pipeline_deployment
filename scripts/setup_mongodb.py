"""
Script to set up MongoDB with sample data
"""
from pymongo import MongoClient
import json
from datetime import datetime

def setup_mongodb():
    # Connect to MongoDB
    client = MongoClient("mongodb://admin:password@localhost:27017/?authSource=admin")
    
    # Create sample database
    db = client["sample_mflix"]
    
    # Sample users data
    users_data = [
        {
            "name": "John Doe",
            "email": "john.doe@email.com",
            "created_at": datetime.now(),
            "preferences": {"genre": "action", "format": "4K"}
        },
        {
            "name": "Jane Smith", 
            "email": "jane.smith@email.com",
            "created_at": datetime.now(),
            "preferences": {"genre": "comedy", "format": "HD"}
        },
        {
            "name": "Bob Johnson",
            "email": "bob.johnson@email.com", 
            "created_at": datetime.now(),
            "preferences": {"genre": "drama", "format": "HD"}
        }
    ]
    
    # Sample movies data
    movies_data = [
        {
            "title": "The Matrix",
            "year": 1999,
            "genres": ["Action", "Sci-Fi"],
            "director": "The Wachowskis",
            "rating": 8.7,
            "runtime": 136
        },
        {
            "title": "Inception",
            "year": 2010,
            "genres": ["Action", "Sci-Fi", "Thriller"],
            "director": "Christopher Nolan",
            "rating": 8.8,
            "runtime": 148
        },
        {
            "title": "The Shawshank Redemption",
            "year": 1994,
            "genres": ["Drama"],
            "director": "Frank Darabont",
            "rating": 9.3,
            "runtime": 142
        }
    ]
    
    # Insert data
    db.users.insert_many(users_data)
    db.movies.insert_many(movies_data)
    
    print("MongoDB setup completed!")
    print(f"Inserted {len(users_data)} users and {len(movies_data)} movies")
    
    client.close()

if __name__ == "__main__":
    setup_mongodb()