WITH prix AS (
    SELECT type_recommandation AS etape, prix_min, COUNT(*) AS effectif
    FROM candidats
    GROUP BY type_recommandation, prix_min
),
duos AS (
    SELECT n.prix_min + h.prix_min AS sous_total,
           SUM(n.effectif * h.effectif) AS nombre
    FROM (SELECT * FROM prix WHERE etape = 'gel_nettoyant') n
    CROSS JOIN (SELECT * FROM prix WHERE etape = 'creme_hydratante') h
    GROUP BY n.prix_min + h.prix_min
)
SELECT d.sous_total + s.prix_min AS prix_total, SUM(d.nombre * s.effectif) AS nombre
FROM duos d
CROSS JOIN (SELECT * FROM prix WHERE etape = 'ecran_solaire') s
GROUP BY d.sous_total + s.prix_min
