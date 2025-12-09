-- marketing_kpis.sql
SELECT month,
       COUNT(*) AS contacts,
       SUM(CASE WHEN deposit='yes' THEN 1 ELSE 0 END) AS converted,
       ROUND(100.0 * SUM(CASE WHEN deposit='yes' THEN 1 ELSE 0 END)::numeric / COUNT(*), 2) AS conversion_rate_pct
FROM banking_marketing
GROUP BY month
ORDER BY CASE month
  WHEN 'jan' THEN 1 WHEN 'feb' THEN 2 WHEN 'mar' THEN 3 WHEN 'apr' THEN 4 WHEN 'may' THEN 5 WHEN 'jun' THEN 6
  WHEN 'jul' THEN 7 WHEN 'aug' THEN 8 WHEN 'sep' THEN 9 WHEN 'oct' THEN 10 WHEN 'nov' THEN 11 WHEN 'dec' THEN 12 END;
