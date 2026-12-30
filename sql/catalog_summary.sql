SELECT
    routine_step,
    COUNT(*) AS product_count,
    MIN(price_min_eur) AS lowest_price_eur,
    ROUND(AVG(price_min_eur), 2) AS avg_lowest_price_eur,
    SUM(CASE WHEN shipping_eur IS NULL THEN 1 ELSE 0 END) AS unknown_shipping_count
FROM catalog
WHERE routine_step IS NOT NULL
GROUP BY routine_step
ORDER BY routine_step;
