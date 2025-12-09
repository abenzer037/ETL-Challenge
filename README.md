# ETL Project

## Services
- Postgres (analytics_dw)
- Airflow (DAGs)
- Metabase (BI)

## Start
1. Place data under `./data/`:
   - `data/banking/train.csv`
   - `data/banking/test.csv`
   - `data/worldbank/worldbank_indicators.json`
   - `data/loans/fedschoolcodelist.xlsx`

2. Build & run:
```bash
docker compose up --build -d
