-- =====================================================================
-- Popula dw.dim_date para o intervalo coberto pelo AdventureWorks
-- (ajustar o intervalo conforme MIN/MAX de OrderDate encontrados no OLTP)
-- =====================================================================
INSERT INTO dw.dim_date (
    date_key, full_date, day_of_month, day_name, day_of_week, is_weekend,
    week_of_year, month_number, month_name, quarter_number, year_number,
    fiscal_year, fiscal_quarter
)
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INT                                   AS date_key,
    d::DATE                                                       AS full_date,
    EXTRACT(DAY FROM d)::SMALLINT                                 AS day_of_month,
    TO_CHAR(d, 'TMDay')                                           AS day_name,
    EXTRACT(DOW FROM d)::SMALLINT + 1                             AS day_of_week,
    (EXTRACT(DOW FROM d) IN (0,6))                                AS is_weekend,
    EXTRACT(WEEK FROM d)::SMALLINT                                AS week_of_year,
    EXTRACT(MONTH FROM d)::SMALLINT                                AS month_number,
    TO_CHAR(d, 'TMMonth')                                         AS month_name,
    EXTRACT(QUARTER FROM d)::SMALLINT                             AS quarter_number,
    EXTRACT(YEAR FROM d)::SMALLINT                                AS year_number,
    -- ano fiscal AdventureWorks: julho a junho
    (EXTRACT(YEAR FROM d) + CASE WHEN EXTRACT(MONTH FROM d) >= 7 THEN 1 ELSE 0 END)::SMALLINT AS fiscal_year,
    (((EXTRACT(MONTH FROM d)::INT + 5) % 12) / 3 + 1)::SMALLINT   AS fiscal_quarter
FROM GENERATE_SERIES('2005-01-01'::DATE, '2016-12-31'::DATE, INTERVAL '1 day') AS d
ON CONFLICT (date_key) DO NOTHING;
