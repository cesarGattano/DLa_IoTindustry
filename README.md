# Data Lake: IoT for industry

## Status
2026 Jun 02: Started (Simplon brief)

## Authors
Cesar Gattano

## Details of the brief

### Context

Vous êtes Data Engineer chez IndustrIA, une ESN spécialisée dans la valorisation des données industrielles. Votre client, un équipementier automobile, exploite 5 lignes de production instrumentées de capteurs (température, pression, temps de fonctionnement). Les données sont aujourd'hui stockées en vrac, sans structure ni gouvernance. La DSI (directeur des systèmes d'information) vous confie la mission de concevoir et déployer un data lake moderne pour centraliser, documenter et sécuriser l'ensemble de ces flux, en vue d'un futur projet de maintenance prédictive.

### Tasks

* Concevoir l'architecture d'un data lake
* Déployer l'infrastructure de stockage objet
* Mettre en place les pipelines d'ingestion
* Cataloguer les données
* Implémenter les règles de gouvernance
* Implémenter les règles de contrôle d'accès.

### Data source

* Synthetic Data from Industrial Sensor Monitoring — Polytechnic Institute of Porto / INESC TEC — Zenodo, avril 2025: https://zenodo.org/records/15277168
    * 5 fichiers CSV représentant 5 lignes de production aux comportements distincts :
        * Line A stable (10 000 enregistrements)
        * Line B à flux moyen
        * Line C turbulente
        * Line D avec pics
        * Line E variable. 
* **Warning:** les schémas diffèrent légèrement d'une ligne à l'autre (casse des colonnes, présence ou absence du champ elapsed_time). Cette hétérogénéité est volontaire et constitue une difficulté centrale du brief.

### Vocabulary

#### Maintenance prédictive

Principe de maintenance d'un système industrielle reposant sur des données de capteurs pour détecter des situations d'anomalies qui pourraient entraîner des dégâts. Elle se base sur l'analyse prédictive de ces données de capteurs.





## Useful links

### minIO

* https://blog.stephane-robert.info/docs/services/stockage/minio/
* https://www.reddit.com/r/selfhosted/comments/1svxsx1/minio_repository_was_archived_on_apr_25_2026/?utm_source=chatgpt.com
* https://blog.elest.io/rustfs-vs-seaweedfs-vs-garage-which-minio-alternative-should-you-pick/

Note: minIO n'est plus maintenu dans sa version open-source. La communauté semble même aller jusqu'à dire que certaines fonctionnalités essentielles ont été supprimées volontairement et que la dernière version ne serait pas celle qui a le plus de valeur.

#### Alternative: Ceph

* https://blog.stephane-robert.info/docs/services/stockage/ceph/

#### Alternative: Seaweed

* https://blog.stephane-robert.info/docs/services/stockage/seaweedfs/

#### Alternative: Garage

* https://blog.stephane-robert.info/docs/services/stockage/garage/
* https://garagehq.deuxfleurs.fr/

----

## Logbook

### Day 1
* Download data from: https://zenodo.org/records/15277168
* Explore the data: `src/explore.ipynb`
* Data architecture modelisation: `diagrams/DB_schema.drawio`
  - Création de clé générique unique pour chaque table pour assurer la traçabilité des données
* Discovering minIO and alternatives: https://blog.stephane-robert.info/docs/services/stockage/minio/ (see other useful links)
  - minIO community étant archivé, je vais tout de même utiliser minIO pour ce projet.
  - Pour le projet fil rouge, je me pencherai sur garage à la place.

