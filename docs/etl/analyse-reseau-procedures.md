# Analyse : réseau de gouvernance et procédures collectives

Première analyse qui exploite le graphe produit par l'ETL Spark ([`spark-graphe.md`](spark-graphe.md)). La question posée : **une entreprise qui partage un dirigeant avec une entreprise en procédure collective a-t-elle plus souvent connu elle-même une procédure ?**

Aucune source seule ne permet d'y répondre. Le RNE donne les dirigeants, BODACC les procédures et SIRENE le référentiel d'entreprises : il faut les trois, reliées par `siren`.

**Périmètre** : tables du premier batch Dataproc (`etl-graphe-62e3f1d-1`, 26/11/2026), c'est-à-dire l'**échantillon `--siren-prefix 30`** (529 136 entreprises, environ 1 %). Requêtes lancées le 03/12/2026, moins de 1 Go lu chacune.

## Requête

```sql
-- Une entreprise liée à une entreprise en difficulté est-elle plus souvent en difficulté ?
WITH fiche AS (
  SELECT siren, derniere_procedure_collective IS NOT NULL AS en_procedure
  FROM `industrial-intelligence-dev.industrial_intelligence.gold.fiche_entreprise`
),
-- Le réseau est stocké une fois par paire : on le rend symétrique.
voisins AS (
  SELECT siren_a AS siren, siren_b AS voisin, type_lien
  FROM `industrial-intelligence-dev.industrial_intelligence.gold.reseau_entreprises`
  UNION ALL
  SELECT siren_b, siren_a, type_lien
  FROM `industrial-intelligence-dev.industrial_intelligence.gold.reseau_entreprises`
),
exposition AS (
  SELECT v.siren, v.type_lien, LOGICAL_OR(f.en_procedure) AS voisin_en_procedure
  FROM voisins v JOIN fiche f ON f.siren = v.voisin
  WHERE v.type_lien IN ('dirigeant_commun', 'personne_morale_commune', 'mandat_personne_morale')
  GROUP BY 1, 2
)
SELECT
  e.type_lien,
  e.voisin_en_procedure,
  COUNT(*) AS entreprises,
  COUNTIF(f.en_procedure) AS en_procedure,
  ROUND(100 * COUNTIF(f.en_procedure) / COUNT(*), 1) AS taux_pct
FROM exposition e JOIN fiche f USING (siren)
GROUP BY 1, 2
ORDER BY 1, 2;
```

Depuis un terminal :

```sh
bq query --project_id=industrial-intelligence-dev --use_legacy_sql=false \
  --maximum_bytes_billed=1000000000 --format=pretty < requete.sql
```

## Résultats sur l'échantillon

| Lien | Voisin en procédure | Entreprises | Dont en procédure | Taux |
|---|---|---:|---:|---:|
| `dirigeant_commun` | non | 1 364 | 74 | 5,4 % |
| `dirigeant_commun` | oui | 203 | 75 | **36,9 %** |
| `mandat_personne_morale` | non | 539 | 17 | 3,2 % |
| `mandat_personne_morale` | oui | 24 | 7 | 29,2 % |
| `personne_morale_commune` | non | 1 846 | 168 | 9,1 % |
| `personne_morale_commune` | oui | 1 085 | 160 | 14,7 % |

Taux global de procédure collective sur l'échantillon : 1,3 %.

Les entreprises liées par un dirigeant commun à une entreprise en procédure ont connu une procédure environ 7 fois plus souvent (36,9 % contre 5,4 %).

## Vérification des paires

Les paires `dirigeant_commun` dont les deux entreprises ont connu une procédure : **54 paires distinctes**. `reseau_entreprises` contient une ligne par dirigeant partagé, d'où des doublons : utiliser `SELECT DISTINCT siren_a, siren_b`.

- 13 paires ont leur dernière procédure **le même jour**, dont 10 citées dans **la même annonce BODACC** : un même jugement vise les deux sociétés (extension de procédure, par exemple). Ce n'est pas une propagation, et ces cas gonflent le taux de 36,9 %.
- Les 41 autres paires ont des dates différentes : de 16 jours à plus d'un an d'écart, avec des grappes de trois sociétés liées en procédure en moins de 10 mois.

## Limites

- **Corrélation, pas causalité.** Le même dirigeant peut mettre ses sociétés en difficulté. La requête ne compare pas les dates : elle ne dit pas qui fait défaut en premier.
- **Dirigeants actuels, procédures passées.** Les pouvoirs viennent de la fiche RNE courante, alors que `derniere_procedure_collective` remonte jusqu'en 2008. Pour une procédure ancienne, rien ne prouve que le dirigeant était en poste à ce moment-là. Il faudra exploiter `historique[]` du RNE.
- **`dirigeant_commun` est une inférence** (même nom, mêmes prénoms, même mois de naissance) : des homonymes peuvent être confondus. Les dirigeants de plus de 50 mandats sont exclus (`MAX_SHARED_MANDATES`).
- **Petits effectifs et échantillon.** 24 entreprises seulement pour `mandat_personne_morale`. À refaire sur le calcul national.
- **Procédure collective ≠ faillite** : la sauvegarde et le redressement peuvent aboutir.
- Les sorties contiennent des données personnelles (dirigeants). Les résultats publiés ici restent agrégés.
