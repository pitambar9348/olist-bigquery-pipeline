from google.cloud import bigquery
import pandas as pd
import os
from dotenv import load_dotenv

load_dotenv()

# Replace with your actual GCP Project ID
PROJECT_ID = os.getenv('GCP_PROJECT_ID')

def test_bigquery_connection(project_id: str):
    try:
        # Initialize client using your Project ID and gcloud credentials
        client = bigquery.Client(project=project_id)
        
        # Test query (0 bytes processed, completely free)
        query = """
            SELECT 
                1 AS status, 
                CURRENT_TIMESTAMP() AS server_time
        """
        
        # Execute query and convert to a pandas DataFrame (tests pyarrow & db-dtypes)
        df = client.query(query).to_dataframe()
        
        print(df)
        
    except Exception as e:
        print(f"Connection failed: {e}")

if __name__ == "__main__":
    test_bigquery_connection(PROJECT_ID)
