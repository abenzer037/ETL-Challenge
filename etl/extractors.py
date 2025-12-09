# etl/extractors.py
"""
Extractors for:
 - banking (train.csv + test.csv) -> merged DataFrame with 'source'
 - worldbank (very large JSON) -> generator of batch dicts
 - student schools (Excel) -> DataFrame
"""

from typing import Iterator, Dict, Any, List
import pandas as pd
import ijson
import os
import logging

log = logging.getLogger("etl.extractors")

def load_banking_csvs(train_path: str, test_path: str) -> pd.DataFrame:
    """Load train/test CSVs, ensure expected columns, rename 'y'->'deposit', add source."""
    
    # FIX: Use sep=None and engine='python' to auto-detect delimiters (commas vs semicolons)
    if os.path.exists(train_path):
        df_train = pd.read_csv(train_path, sep=';', engine='python')
    else:
        df_train = pd.DataFrame()
        
    if os.path.exists(test_path):
        df_test = pd.read_csv(test_path, sep=';', engine='python')
    else:
        df_test = pd.DataFrame()

    if not df_train.empty:
        df_train['source'] = 'train'
    if not df_test.empty:
        df_test['source'] = 'test'

    # union columns
    cols = set(df_train.columns) | set(df_test.columns)
    df_train = df_train.reindex(columns=cols)
    df_test = df_test.reindex(columns=cols)

    merged = pd.concat([df_train, df_test], ignore_index=True, sort=False)

    # Renaming y -> deposit 
    if 'y' in merged.columns and 'deposit' not in merged.columns:
        merged = merged.rename(columns={'y': 'deposit'})

    # expected banking columns
    expected = ["age","job","marital","education","default","balance","housing","loan",
                "contact","day","month","duration","campaign","pdays","previous","poutcome","deposit","source"]
    
    # Ensure all expected columns exist
    for c in expected:
        if c not in merged.columns:
            merged[c] = pd.NA

    log.info(f"Loaded banking data. Shape: {merged.shape}")
    return merged[expected]

def stream_worldbank_json(json_path: str, batch_size: int = 5000) -> Iterator[List[Dict[str, Any]]]:
    """
    Stream World Bank JSON and yield batches of row dicts:
    {country_code, country_name, indicator_code, indicator_name, year, value}
    """
    if not os.path.exists(json_path):
        raise FileNotFoundError(json_path)

    with open(json_path, "rb") as fh:
        # Try common paths: { "root": [ ... ] } -> root.item
        try:
            parser = ijson.items(fh, 'root.item')
            # peek first element to validate
            first = next(parser)
            fh.seek(0)
            parser = ijson.items(fh, 'root.item')
        except Exception:
            fh.seek(0)
            parser = ijson.items(fh, 'item')

        batch: List[Dict[str, Any]] = []
        for country in parser:
            c_code = country.get("Country Code") or country.get("countryCode") or country.get("CountryCode")
            c_name = country.get("Country Name") or country.get("countryName") or country.get("CountryName")
            indicators = country.get("Indicators") or country.get("indicators") or []
            for ind in indicators:
                ind_code = ind.get("Indicator Code") or ind.get("indicatorCode") or ind.get("IndicatorCode")
                ind_name = ind.get("Indicator Name") or ind.get("indicatorName") or ind.get("IndicatorName")
                years = ind.get("Years") or ind.get("years") or []
                for yr in years:
                    year = yr.get("Year") or yr.get("year")
                    raw_val = yr.get("Indicator Value for Year") or yr.get("indicatorValue") or yr.get("value") or ""
                    value = None
                    if raw_val is None or raw_val == "":
                        value = None
                    else:
                        try:
                            value = float(raw_val)
                        except Exception:
                            value = None
                    row = {
                        "country_code": c_code,
                        "country_name": c_name,
                        "indicator_code": ind_code,
                        "indicator_name": ind_name,
                        "year": int(year) if year and str(year).isdigit() else None,
                        "value": value
                    }
                    batch.append(row)
                    if len(batch) >= batch_size:
                        yield batch
                        batch = []
        if batch:
            yield batch

def load_school_excel(excel_path: str, sheet_name=0) -> pd.DataFrame:
    """Load fedschoolcodelist.xlsx with openpyxl engine, keep expected cols."""
    if not os.path.exists(excel_path):
        raise FileNotFoundError(excel_path)
    
    df = pd.read_excel(excel_path, sheet_name=sheet_name, engine='openpyxl', dtype=str)
    
    # Normalize column names 
    col_map = {c: c.strip() for c in df.columns}
    df = df.rename(columns=col_map)
    
    expected = ["SchoolCode","SchoolName","Address","City","StateCode","ZipCode","Province","Country","PostalCode"]
    for c in expected:
        if c not in df.columns:
            df[c] = pd.NA
            
    return df[expected].astype(object)