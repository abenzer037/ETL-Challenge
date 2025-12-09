-- loan_school_geo.sql
SELECT school_code, school_name, city, state_code, country
FROM student_loan_schools
WHERE country IS NOT NULL
ORDER BY country, city;
