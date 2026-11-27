# Guide Gephi - analyse du réseau de transactions

Gephi (https://gephi.org, version 0.10 ou supérieure) est un logiciel client installé sur le poste :
il n'est pas conteneurisé. Il est alimenté par les exports du Data Lab produits par `run.sh`
(`gephi/export_gephi.py` lit les collections MongoDB `graph_nodes` et `graph_edges`).

## Fichiers produits dans `output/gephi/`

| Fichier | Contenu | Usage conseillé |
|---|---|---|
| `suspect.gexf` | Sous-graphe des flux frauduleux avérés, déjà spatialisé et coloré par communauté | Captures d'écran du rapport |
| `transfers.gexf` | Réseau des virements entre clients (aucune étiquette de fraude utilisée) | Démontrer la détection des hubs par la structure seule |
| `full.gexf` | Tous les flux agrégés entre comptes | Vue d'ensemble, filtres |
| `*_nodes.csv` / `*_edges.csv` | Mêmes données au format « Laboratoire de données » | Import alternatif |
| `network_analysis.json` | Statistiques calculées (modularité, communautés, hubs) | Vérifier les résultats Gephi |
| `apercu_*.png` | Aperçus générés automatiquement (networkx) | En attendant les captures Gephi |

Alternative depuis MongoDB (sans Python) :

```bash
docker compose exec mongodb mongoexport -u fraud_app -p AppMongo2026 --authenticationDatabase frauddb \
  -d frauddb -c graph_edges --type=csv --fields source,target,tx_count,total_amount,fraud_count \
  --query '{"suspect_subgraph": true}' -o /tmp/edges.csv
docker compose cp mongodb:/tmp/edges.csv ./output/gephi/edges_mongoexport.csv
```
(renommer ensuite les colonnes `source,target` en `Source,Target` pour l'import Gephi).

## Procédure

1. **Ouvrir** : *Fichier > Ouvrir* → `output/gephi/transfers.gexf` → type de graphe **Orienté** → *OK*.
2. **Statistiques** (panneau *Statistiques*, à droite) :
   * *Degré moyen* → crée les colonnes Degré, Degré entrant, Degré sortant ;
   * *Modularité* (algorithme de Louvain, résolution 1.0, « utiliser les poids ») → colonne *Modularity Class* ;
   * *PageRank* (orienté, poids des arêtes) → colonne *PageRank*.
3. **Apparence** :
   * Nœuds → Couleur → *Partition* → *Modularity Class* → Appliquer ;
   * Nœuds → Taille → *Classement* → *Degré entrant* (min 5, max 60) → Appliquer.
4. **Spatialisation** : *ForceAtlas 2* (cocher « Empêcher le recouvrement », gravité 1, échelle 10),
   lancer puis arrêter quand la forme est stable.
5. **Identifier les hubs** : *Laboratoire de données* → trier par *Degré entrant* décroissant.
   Les comptes en tête qui reçoivent des virements de nombreux émetteurs différents et
   redistribuent aussitôt (attribut `amount_out` proche de `amount_in`) sont des **mules** ;
   les comptes vers lesquels plusieurs mules convergent sont des **collecteurs**.
6. **Filtrer** (panneau *Filtres*) : *Attributs > Plage > fraud_tx* ≥ 1 pour isoler les comptes impliqués,
   ou *Topologie > Degré entrant* ≥ 4 pour ne garder que les hubs.
7. **Exporter les captures** : onglet *Prévisualisation* → *Rafraîchir* → *Exporter : PNG/SVG/PDF*.
   Captures attendues dans le rapport :
   * `gephi_transfers_modularite.png` : réseau de virements coloré par communauté, taille = degré entrant ;
   * `gephi_suspect_hubs.png` : sous-graphe suspect avec les étiquettes des 10 premiers hubs ;
   * `gephi_laboratoire_hubs.png` : tableau trié par degré entrant.

## Lecture attendue

* Les communautés légitimes sont petites (cercles d'amis / bénéficiaires habituels).
* Chaque réseau de mules forme une **étoile** : de nombreuses victimes → quelques mules → un collecteur.
  La modularité isole chaque réseau dans sa propre communauté.
* Les agents de retrait (CASH_OUT) ont un très fort degré entrant dans `full.gexf` mais sont légitimes :
  c'est pourquoi l'analyse des hubs se fait sur le **réseau de virements** (`transfers.gexf`).
* Les valeurs de modularité et la liste des hubs obtenues dans Gephi doivent être cohérentes avec
  `network_analysis.json` (même algorithme de Louvain ; de légères variations sont normales car l'algorithme
  est stochastique).
