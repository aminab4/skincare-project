SELECT b.budget,
       SUM(CASE WHEN p.prix_total <= b.budget THEN p.nombre ELSE 0 END) AS accessibles,
       SUM(p.nombre) AS total
FROM VALUES (15), (20), (25) AS b(budget)
CROSS JOIN distribution AS p
GROUP BY b.budget
ORDER BY b.budget
