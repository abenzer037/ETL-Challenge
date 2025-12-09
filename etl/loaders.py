# etl/loaders.py
"""
Postgres loader helpers using SQLAlchemy for connections and COPY for bulk inserts.
"""

import io
import pandas as pd
from sqlalchemy import create_engine, text
import os
import logging

log = logging.getLogger("etl.loaders")
log.setLevel(logging.INFO)

def get_engine(db_url: str = None):
    if db_url is None:
        # Default to the correct postgres user for Docker
        db_url = os.getenv("DATABASE_URL", "postgresql+psycopg2://postgres:postgres@postgres:5432/analytics_dw")
    return create_engine(db_url, pool_pre_ping=True)

class PostgresLoader:
    def __init__(self, db_url: str = None):
        self.engine = get_engine(db_url)

    @staticmethod
    def _df_to_buffer(df: pd.DataFrame) -> io.StringIO:
        buf = io.StringIO()
        # na_rep='\\N' matches the NULL format 
        df.to_csv(buf, index=False, header=False, na_rep='\\N')
        buf.seek(0)
        return buf

    def bulk_insert(self, table: str, df: pd.DataFrame, columns: list):
        if df.empty:
            log.info("No rows for table %s", table)
            return 0
        
        buf = self._df_to_buffer(df[columns])
        
        with self.engine.begin() as conn:
            # FIX: Access the raw connection
            raw = conn.connection
            cur = raw.cursor()
            
            cols = ",".join(columns)
            # FIX: Added "NULL '\\N'" so Postgres treats \N as NULL instead of text
            sql = f"COPY {table} ({cols}) FROM STDIN WITH (FORMAT CSV, NULL '\\N')"
            cur.copy_expert(sql, buf)
            
        log.info("Inserted %s rows into %s", len(df), table)
        return len(df)

    def upsert_worldbank_batch(self, batch_rows):
        if not batch_rows:
            return 0
        df = pd.DataFrame(batch_rows)
        
        with self.engine.begin() as conn:
            # 1. Create Temp Table
            conn.execute(text("CREATE TEMP TABLE tmp_wb (country_code TEXT, country_name TEXT, indicator_code TEXT, indicator_name TEXT, year INT, value NUMERIC) ON COMMIT DROP"))
            
            buf = self._df_to_buffer(df[['country_code','country_name','indicator_code','indicator_name','year','value']])
            
            raw = conn.connection
            cur = raw.cursor()
            
            # 2. Bulk Load into Temp Table (with NULL handling)
            cur.copy_expert("COPY tmp_wb (country_code,country_name,indicator_code,indicator_name,year,value) FROM STDIN WITH (FORMAT CSV, NULL '\\N')", buf)
            
    
            # 3. Perform Upsert
            upsert_sql = """
            INSERT INTO worldbank_indicators (country_code,country_name,indicator_code,indicator_name,year,value)
            SELECT country_code,country_name,indicator_code,indicator_name,year,value FROM tmp_wb
            ON CONFLICT (country_code,indicator_code,year) DO UPDATE SET
                country_name = EXCLUDED.country_name,
                indicator_name = EXCLUDED.indicator_name,
                value = EXCLUDED.value;
            """
            conn.execute(text(upsert_sql))
            
        return len(df)

    def load_banking(self, df: pd.DataFrame):
        columns = ["source","age","job","marital","education","credit_default","balance","housing","loan",
                   "contact","day","month","duration","campaign","pdays","previous","poutcome","deposit","deposit_flag"]
        # Align df
        df2 = df.copy()
        if 'default' in df2.columns and 'credit_default' not in df2.columns:
            df2['credit_default'] = df2['default']
        for c in columns:
            if c not in df2.columns:
                df2[c] = pd.NA
        return self.bulk_insert("banking_marketing", df2[columns], columns)

    def load_schools(self, df: pd.DataFrame):
        # FIX: Renaming Excel columns (CamelCase) to DB columns (snake_case)
        rename_map = {
            "SchoolCode": "school_code",
            "SchoolName": "school_name",
            "Address": "address",
            "City": "city",
            "StateCode": "state_code",
            "ZipCode": "zip_code",
            "Province": "province",
            "Country": "country",
            "PostalCode": "postal_code"
        }
        
        df_renamed = df.rename(columns=rename_map)
        
        db_columns = [
            "school_code", "school_name", "address", "city", 
            "state_code", "zip_code", "province", "country", "postal_code"
        ]

        for c in db_columns:
            if c not in df_renamed.columns:
                df_renamed[c] = pd.NA

        return self.bulk_insert("student_loan_schools", df_renamed[db_columns], db_columns)