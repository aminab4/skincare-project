SELECT prix_total, COUNT(*) AS nombre
FROM routines
GROUP BY prix_total
