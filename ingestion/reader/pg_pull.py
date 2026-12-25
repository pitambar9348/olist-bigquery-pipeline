from collections.abc import Iterator
import os
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import Engine

load_dotenv()

class PgPull:
    def __init__(self, db_url: str | None = None, schema: str = 'raw'):
        self.db_url = db_url or os.getenv("DATABASE_URL")
        if not self.db_url:
            raise ValueError("Database URL must be provided or set in DATABASE_URL.")
        self.schema = schema

        self.engine: Engine = create_engine(self.db_url)

    def stream_table_chunks(self, table_name: str, chunk: int = 1000) -> Iterator[list[dict]]:
        query = text(f'SELECT * FROM "{self.schema}"."{table_name}"')

        with self.engine.connect() as conn:
            conn = conn.execution_options(stream_results=True)
            for df_chunk in pd.read_sql_query(query, con=conn, chunksize=chunk):
                yield df_chunk.where(df_chunk.notna(), None).to_dict(orient='records')

    def get_column_name(self, table_name: str) -> list[str]:
        inspector = inspect(self.engine)
        columns = inspector.get_columns(table_name, schema=self.schema)
        return [col["name"] for col in columns]

    def get_row_count(self, table_name: str) -> int:
        query = text(f'SELECT COUNT(*) FROM "{self.schema}"."{table_name}"')
        with self.engine.connect() as conn:
            return conn.execute(query).scalar_one()

    def close(self):
        self.engine.dispose()



if __name__ == '__main__':
    print(PgPull().get_column_name('sellers'))
