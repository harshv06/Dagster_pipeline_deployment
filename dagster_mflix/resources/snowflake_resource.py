from dagster import ConfigurableResource
from typing import Optional
import snowflake.connector
import pandas as pd

class SnowflakeResource(ConfigurableResource):
    """Fixed SnowflakeResource - renamed schema to snowflake_schema to avoid conflict"""
    
    account: str
    user: str 
    password: str
    warehouse: str
    database: str
    snowflake_schema: str  # Renamed from 'schema' to avoid shadowing parent attribute
    
    def get_connection(self):
        """Create and return Snowflake connection"""
        print(f"Connecting with account={self.account}, user={self.user}")
        return snowflake.connector.connect(
            user=self.user,
            password=self.password,
            account=self.account,
            warehouse=self.warehouse,
            database=self.database,
            schema=self.snowflake_schema,  # Use the renamed field
        )
    
    def test_connection(self):
        """Test the connection"""
        try:
            conn = self.get_connection()
            cursor = conn.cursor()
            cursor.execute("SELECT 1")
            result = cursor.fetchone()
            cursor.close()
            conn.close()
            return True
        except Exception as e:
            print(f"Connection test failed: {e}")
            return False
    
    def create_table_if_not_exists(self, table_name: str, df: pd.DataFrame):
        """Create table based on DataFrame schema"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            # Generate CREATE TABLE statement based on DataFrame dtypes
            columns = []
            for col_name, dtype in df.dtypes.items():
                if dtype == 'object':
                    columns.append(f"{col_name} VARCHAR(16777216)")
                elif dtype in ['int64', 'int32']:
                    columns.append(f"{col_name} NUMBER(38,0)")
                elif dtype in ['float64', 'float32']:
                    columns.append(f"{col_name} FLOAT")
                elif dtype == 'datetime64[ns]':
                    columns.append(f"{col_name} TIMESTAMP")
                else:
                    columns.append(f"{col_name} VARCHAR(16777216)")
            
            create_sql = f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
                {', '.join(columns)},
                ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
            )
            """
            
            cursor.execute(create_sql)
            conn.commit()
            
        finally:
            cursor.close()
            conn.close()
    
    def insert_dataframe(self, table_name: str, df: pd.DataFrame, if_exists: str = "append"):
        """Insert DataFrame into Snowflake table"""
        conn = self.get_connection()
        
        try:
            # Convert DataFrame to records for insertion
            from snowflake.connector.pandas_tools import write_pandas
            
            success, nchunks, nrows, _ = write_pandas(
                conn, 
                df, 
                table_name,
                auto_create_table=False,
                overwrite=(if_exists == "replace")
            )
            
            return {"success": success, "chunks": nchunks, "rows": nrows}
            
        finally:
            conn.close()