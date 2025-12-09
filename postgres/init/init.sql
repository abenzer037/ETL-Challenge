-- init.sql: create schemas and tables (idempotent)

CREATE TABLE IF NOT EXISTS banking_marketing (
    id SERIAL PRIMARY KEY,
    source TEXT,
    age INT,
    job TEXT,
    marital TEXT,
    education TEXT,
    credit_default TEXT,
    balance NUMERIC,
    housing TEXT,
    loan TEXT,
    contact TEXT,
    day INT,
    month TEXT,
    duration INT,
    campaign INT,
    pdays INT,
    previous INT,
    poutcome TEXT,
    deposit TEXT,
    deposit_flag INT,
    created_at TIMESTAMP DEFAULT now()
);

CREATE TABLE IF NOT EXISTS worldbank_indicators (
    country_code TEXT,
    country_name TEXT,
    indicator_code TEXT,
    indicator_name TEXT,
    year INT,
    value NUMERIC,
    PRIMARY KEY (country_code, indicator_code, year)
);

CREATE TABLE IF NOT EXISTS student_loan_schools (
    id SERIAL PRIMARY KEY,
    school_code TEXT UNIQUE,
    school_name TEXT,
    address TEXT,
    city TEXT,
    state_code TEXT,
    zip_code TEXT,
    province TEXT,
    country TEXT,
    postal_code TEXT,
    updated_at TIMESTAMP DEFAULT now()
);

-- analytic/materialized tables
CREATE TABLE IF NOT EXISTS fact_marketing_funnel (
    month TEXT,
    contacts INT,
    converted INT,
    conversion_rate DOUBLE PRECISION,
    generated_at TIMESTAMP DEFAULT now()
);

CREATE TABLE IF NOT EXISTS fact_indicator_series_agg (
    country_code TEXT,
    country_name TEXT,
    year INT,
    value DOUBLE PRECISION,
    value_prev DOUBLE PRECISION,
    yoy DOUBLE PRECISION,
    rolling DOUBLE PRECISION,
    generated_at TIMESTAMP DEFAULT now()
);
