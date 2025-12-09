# etl/cleaners.py
"""
Cleaning logic for each dataset.
"""

import pandas as pd
import numpy as np
from typing import Any

class BankMarketingCleaner:
    def __init__(self):
        self.allowed_jobs = {"admin.","unknown","unemployed","management","housemaid","entrepreneur",
                             "student","blue-collar","self-employed","retired","technician","services"}
        self.allowed_marital = {"married","divorced","single"}
        self.allowed_education = {"unknown","secondary","primary","tertiary"}
        self.allowed_contact = {"unknown","telephone","cellular"}
        self.allowed_poutcome = {"unknown","other","failure","success"}

    def clean(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()

        # FIX 1: Rename 'y' to 'deposit' 
        if 'y' in df.columns:
            df = df.rename(columns={'y': 'deposit'})

        # strip + lowercase textual fields
        text_cols = ["job","marital","education","default","housing","loan","contact","poutcome","month","deposit","source"]
        for c in text_cols:
            if c in df.columns:
                df[c] = df[c].astype(str).str.strip().str.lower().replace({'nan': None, 'none': None, '': None})

        # numeric conversions
        num_cols = ["age","balance","day","duration","campaign","pdays","previous"]
        for c in num_cols:
            if c in df.columns:
                df[c] = pd.to_numeric(df[c], errors='coerce')

        # normalize month
        if "month" in df.columns:
            month_map = {
                'january':'jan','february':'feb','march':'mar','april':'apr','may':'may','june':'jun',
                'july':'jul','august':'aug','september':'sep','october':'oct','november':'nov','december':'dec'
            }
            df['month'] = df['month'].replace(month_map)

        # deposit flag calculation
        if "deposit" in df.columns:
            # Map yes/no to 1/0
            df['deposit_flag'] = df['deposit'].map({'yes': 1, 'no': 0})
            # Fill NaN with 0 
            df['deposit_flag'] = df['deposit_flag'].fillna(0).astype(int)
        else:
            df['deposit_flag'] = 0

        # enforce domain values or set 
        if 'job' in df.columns: df['job'] = df['job'].where(df['job'].isin(self.allowed_jobs), other=None)
        if 'marital' in df.columns: df['marital'] = df['marital'].where(df['marital'].isin(self.allowed_marital), other=None)
        if 'education' in df.columns: df['education'] = df['education'].where(df['education'].isin(self.allowed_education), other=None)
        if 'contact' in df.columns: df['contact'] = df['contact'].where(df['contact'].isin(self.allowed_contact), other=None)
        if 'poutcome' in df.columns: df['poutcome'] = df['poutcome'].where(df['poutcome'].isin(self.allowed_poutcome), other=None)

        # replace empty-like with None Postgres  NULL
        df = df.replace({np.nan: None, '': None})
        return df

class WorldBankCleaner:
    def clean(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()
        # strip text fields
        for c in ['country_code','country_name','indicator_code','indicator_name']:
            if c in df.columns:
                df[c] = df[c].astype(str).str.strip()
        
        # Ensure year is integer
        df['year'] = pd.to_numeric(df['year'], errors='coerce').astype('Int64')
        
        # Ensure value is numeric (floats)
        df['value'] = pd.to_numeric(df['value'], errors='coerce')
        
        # drop invalid rows where keys are missing
        df = df.dropna(subset=['year','indicator_code'])
        return df

class SchoolCleaner:
    def clean(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()
        for c in df.columns:
            # Convert to string but handle NaNs gracefully
            df[c] = df[c].astype(str).str.strip().replace({'nan': None, '': None, 'none': None})
        return df