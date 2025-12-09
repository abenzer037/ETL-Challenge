-- worldbank_ts.sql
SELECT country_code, year, AVG(value) AS value
FROM worldbank_indicators
WHERE indicator_code = 'NY.GDP.MKTP.CD'
GROUP BY country_code, year
ORDER BY country_code, year;
