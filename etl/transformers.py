# etl/transformers.py
"""
Analytical transforms: funnel, cohort, timeseries, pivot
"""

import pandas as pd
import numpy as np
from typing import Optional

def marketing_funnel(df: pd.DataFrame, groupby: str = "month") -> pd.DataFrame:
    df = df.copy()
    if groupby not in df.columns:
        groupby = "month"
    grp = df.groupby(groupby).agg(contacts=('deposit_flag','count'),
                                  converted=('deposit_flag','sum')).reset_index()
    grp['conversion_rate'] = grp['converted'] / grp['contacts']
    return grp.sort_values(groupby)

def cohort_analysis(df: pd.DataFrame, customer_id_col: str = "customer_id", date_col: str = "contact_date", period: str = "M"):
    if customer_id_col not in df.columns or date_col not in df.columns:
        return pd.DataFrame()
    
    df = df.copy()
    df[date_col] = pd.to_datetime(df[date_col], errors='coerce')
    
    # Calculate cohort (first touch)
    first_touch = df.sort_values(date_col).groupby(customer_id_col)[date_col].first().reset_index().rename(columns={date_col:'cohort_date'})
    first_touch['cohort_period'] = first_touch['cohort_date'].dt.to_period(period)
    
    df = df.merge(first_touch[[customer_id_col,'cohort_period']], on=customer_id_col, how='left')
    df['event_period'] = df[date_col].dt.to_period(period)
    
    # Calculate cohort index (months since first touch)
    df['cohort_age'] = (df['event_period'].astype('period') - df['cohort_period'].astype('period')).apply(lambda x: x.n if hasattr(x, 'n') else 0).fillna(0).astype(int)
    
    df['converted'] = df['deposit_flag'].astype(int)
    res = df.groupby(['cohort_period','cohort_age']).agg(customers=(customer_id_col, lambda s: s.nunique()), conversions=('converted','sum')).reset_index()
    res['conversion_rate'] = res['conversions'] / res['customers']
    return res

def timeseries_aggregation(wb_df: pd.DataFrame, indicator_code: Optional[str] = None, window: int = 5) -> pd.DataFrame:
    df = wb_df.copy()
    if indicator_code:
        df = df[df['indicator_code'] == indicator_code]
    df = df.dropna(subset=['year','value'])
    df['year'] = df['year'].astype(int)
    
    agg = df.groupby(['country_code','country_name','year']).agg(value=('value','mean')).reset_index().sort_values(['country_code','year'])
    agg['value_prev'] = agg.groupby('country_code')['value'].shift(1)
    agg['yoy'] = (agg['value'] - agg['value_prev']) / agg['value_prev']
    
    if window and window > 1:
        agg['rolling'] = agg.groupby('country_code')['value'].transform(lambda s: s.rolling(window, min_periods=1).mean())
    return agg

def country_indicator_pivot(wb_df: pd.DataFrame, year: Optional[int] = None) -> pd.DataFrame:
    df = wb_df.copy()
    if year:
        df = df[df['year'] == year]
    else:
        df = df.sort_values('year').groupby(['country_code','indicator_code']).tail(1)
    
    pivot = df.pivot_table(index='country_code', columns='indicator_code', values='value', aggfunc='first').reset_index()
    return pivot