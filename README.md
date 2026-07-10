# Data Lake: IoT for industry

## ℹ️ Status
* 2026 Jun 02: Started (Simplon brief: 1st week)
* 2026 Jul 07: Continued (Simplon brief: last week)

---

## 🧑🏻‍💻​ Authors
Cesar Gattano

---

## 📃​ Details of the brief

### Contexte

Vous êtes Data Engineer chez IndustrIA, une ESN spécialisée dans la valorisation des données industrielles. Votre client, un équipementier automobile, exploite 5 lignes de production instrumentées de capteurs (température, pression, temps de fonctionnement). Les données sont aujourd'hui stockées en vrac, sans structure ni gouvernance. La DSI *[directeur des systèmes d'information]* vous confie la mission de concevoir et déployer un data lake moderne pour centraliser, documenter et sécuriser l'ensemble de ces flux, en vue d'un futur projet de maintenance prédictive.

### Tâches

* Concevoir l'architecture d'un data lake
* Déployer l'infrastructure de stockage objet
* Mettre en place les pipelines d'ingestion
* Cataloguer les données
* Implémenter les règles de gouvernance
* Implémenter les règles de contrôle d'accès.

### Data source

* Données synthétiques: Industrial Sensor Monitoring — Polytechnic Institute of Porto / INESC TEC — Zenodo, avril 2025: https://zenodo.org/records/15277168
    * 5 fichiers CSV représentant 5 lignes de production aux comportements distincts :
        * Line A stable (10 000 enregistrements)
        * Line B à flux moyen
        * Line C turbulente
        * Line D avec pics
        * Line E variable. 
* **Avertissement:** les schémas diffèrent légèrement d'une ligne à l'autre (casse des colonnes, présence ou absence du champ elapsed_time). Cette hétérogénéité est volontaire et constitue une difficulté centrale du brief.

### Vocabulaire

#### Bucket

C'est un conteneur logique pour regrouper des objets (similaire à un répertoire racine). Par objet, on entend un fichier stocké avec ses métadonnées (nom, taille, type MIME, version).

*Note: le type MIME [Multipurpose Internet Mail Extensions], aussi appelé type de médias, est un format de données sur internet en deux parties.*

#### Erasure coding (codage par effacement)

Les données sont divisées en blocs de données et blocs de parité. Cela permet de reconstruire les données en cas de perte de disques.

*Configuration typique: 4 données + 4 parité = 8 disques minimum*

#### Mode distribué

Plusieurs noeuds forment un cluster. Grâce à la réplication automatique des données sur plusieurs noeuds, le cluster présente une tolérance aux pannes de noeuds.

#### Maintenance prédictive

Principe de maintenance d'un système industrielle reposant sur des données de capteurs pour détecter des situations d'anomalies qui pourraient entraîner des dégâts. Elle se base sur l'analyse prédictive de ces données de capteurs.

---

## 🛠️​ Mise en place

Après avoir cloner le repo, veuillez suivre les étapes suivantes pour
mettre en place un environnement de travail fonctionnel.

### 1️⃣ Création des fichiers environnements

* Copier-coller le template du fichier environnement `.env` et adaptez-le à votre convenance:
```bash
cp .env.example .env
```

* Note: pour donner une valeur à AIRFLOW_UID
```bash
echo -e "AIRFLOW_UID=$(id -u)" >> .env
```
  

### 2️⃣ Création des répertoires manquants

Certains répertoires sont ignorés par git, il est nécessaire de les créer
manuellement:

```bash
mkdir -p ./dags ./logs ./plugins ./config ./data
```


### 3️⃣ Création des conteneurs docker

L'environnement est divisé en différentes parties isolées communiquant a travers des réseaux et stockant des données de façon pérenne sur des volumes. Tout est mis en place grâce à l'éxecution des instructions du docker compose :

* `docker-compose.yaml`
```bash
docker compose up -d
```

*Note: il est possible d'attacher un terminal au conteneur `minio-mc` pour accéder au CLI minio et communiquer avec le data lake et l'administrer*

### 4️⃣ Création et administration du data lake sur le serveur minio

* Dans un terminal attaché au conteneur `minio-mc`:
  * Lancer le script `/scripts/setup.sh` pour:
    * Créer les buckets
    * Créer les utilisateurs
    * Créer les politiques de contrôle d'accès et les attacher aux utilisateurs
    * Mettre en place les règles de cycle de vie sur les buckets
```bash
chmod u+x scripts/setup.sh
./scripts/setup.sh
```

### 5️⃣ Téléchargement vers le serveur minio des fichiers sources
* Télécharger localement les fichiers sources dans `./data/download`
  * https://zenodo.org/records/15277168
* Lancer le script python `./src/upload_raw_files.py`
```bash
python ./src/upload_raw_files.py
```

---


## 🔢​ Traitement des données

Le traitement des données est illustré dans le diagramme `./diagrams/DB_schema.svg`

Des pipelines airflow permettent la transformation des données entre les différents buckets. L'éxecution de ces pipelines se fait manuellement à partir de l'interface web airflow (voir partie interface utilisateur pour les détails de connexion)

### DAG 1: `./dags/partition_raw_data.py`

1. Téléchargement des données brutes depuis le bucket `raw` sur le serveur minIO.
2. Uniformisation des données:
    * Création d'un champ `uuid` comme clé primaire pour la traçabilité des données au cours du traitement,
    * Conversion du champ `timestamp` au format `datetime64[s]`,
    * Renommage des colonnes (casse minuscule),
    * Conversion du champ `label` en `isAnomaly`, type booléen, et
    * Ajout d'un champ `production_line`, type `strEnum` (A, B, C, D, E).
3. Partitionnement des tables par année puis par mois.
4. Chargement des partitions dans le bucket `staging` sur le serveur minIO.

### DAG 2: `./dags/model_staged_data.py`

Sélection d'une partition via une année et un mois à traiter:
1. Téléchargement des données traitées de la partition sélectionnée depuis le bucket `staging` sur le serveur minIO.
2. Création d'une table de dimension temps associée à la partition sélectionnée.
3. Mise à jour de la table de dimension ligne de production (unique).
4. Création d'une table de faits associée à la partition sélectionnée.
5. Chargement des partitions dans le bucket `curated` sur le serveur minIO

### DAG 3: `./dags/archive_curated_data.py`

*Note: ce DAG existe car la documentation minIO n'a pas révélé de commande simple permettant d'archiver des objets d'un bucket vers un
autre sur le même cluster minIO. L'utilisation de airflow s'est révélé
être la méthode la plus simple.*

1. Récupération de la dernière partition year=.../month=... de la table de dimension temps depuis le bucket curated pour la copier dans le bucket archive
2. Fusion des tables de dimension ligne de production entre les buckets curated et archive pour mettre à jour la version sur le bucket archive
3. Récupération de la dernière partition year=.../month=... de la table des faits depuis le bucket curated pour la copier dans le bucket archive

---

## 🔏 Gouvernance & sécurité

La gouvernance et la sécurité du data lake se fait à travers deux outils:
* minIO pour l'administration du data lake
* OpenMetaData pour la gouvernance sur la base de la collecte des métadonnées

### ⚙️ Gouvernance & sécurité avec minIO

#### 🛑 Politiques de contrôle d'accès

Les politiques de contrôle d'accès sont définis pour des utilisateurs.
Les utilisateurs et les politiques d'accès ont été ajoutés durant la mise en place via le script `./scripts/minio_setup.sh`, de même que l'attachement de ces politiques aux utilisateurs.

Les fichiers de configuration des politiques de contrôle d'accès sont disponibles dans `./minio/policies`. Les politiques de contrôle d'accès sont importés dans le cluster minio comme suit:
```bash
mc admin policy create local anonymous-read-only-policy policies/AnonymousReadOnly.json
```

Ils sont ensuite associés aux utilisateurs comme suit:
```bash
mc admin policy attach local data-analyst-policy --user data-analyst
```

Voir `./scripts/minio_setup.sh` pour plus de détails.


#### 🗑️ Cycle de vie des objets: suppression

Les règles de cycle de vie des objets sont associés aux buckets. Ils sont appliqués durant la mise en place par le script `./scripts/minio_setup.sh`.

Les fichiers de configuration des cycle de vie sont regroupés dans le dossier `./minio/lifecycles`. Ils sont importés dans le cluster minio comme suit :
```bash
mc ilm rule import local/raw < lifecycles/ilm_rule_raw.json
```
Seules des règles de suppression après X jours ont été explorés.

Voir `./scripts/minio_setup.sh` pour plus de détails.


#### 🗃️ Cycle de vie des objets: archivage

En général l'archivage se fait vers une base de données moins coûteuses en hébergement. Ainsi, le scénario d'avoir
un bucket archive sur le même cluster n'a pas de sens ici. Pour que cela soit conforme à un besoin réel, il faudrait que le bucket
archive soit herbergé sur un autre data lake et que celui-ci soit déclaré comme Tier pour minio. (Voir dans ce cas la documentation de la commande `mc ilm tier`)

Le temps manquant, cette partie a été remplacé par de la mirgation de bucket, plutôt que de l'archivage.


### Gouvernance & Sécurité via OpenMetaData

OpenMetaData permet de collecter les métadonnées des différentes ressources du projet. Sur la base de ce catalogue de métadonnées, une gouvernance peut-être établis dans un contexte d'entreprise.

Voici les différentes fonctionnalités de OpenMetaData qui ont été explorées :
1. Création du domaine Data-Lake-IoT-Industrial
2. Création du sous-domaine Ingestion & Transformation des données
3. Création du sous-domaine Analyse des données
4. Création du sous-domaine Administration
5. Création de l'équipe Data Engineering
6. Création de l'équipe Data Analytics
7. Création d'utilisateurs
8. Création d'un service storage S3 minio
9. Enregistrement des différentes informations (domaine, proprio, niveau, attestation, description)
10. Création d'un service pipeline airflow
11. Composition du lignage
12. Création du produit de données Production
   
#### Création du domaine Data-Lake-IoT-Industrial
![Screenshot application OpenMetaData: création d'un domaine](images/omd_domaine.png)

*Left-1st-sidebar: Data Marketplace > Domaines > Ajouter un domaine > Remplir les champs*

Notes:
* Si un champ d'étiquettes, un glossaire et une équipe n'ont pas encore été créée, ils pourront être ajouté après coup

#### Création des sous-domaines *Ingestion & Transformation des données* et *Analyse des données*
![Screenshot application OpenMetaDatra: création d'un sous-domaine](images/omd_sous-domaine.png)

*Depuis la page du domaine*

#### Création des équipes *Data Engineering* et *Data Analytics*
![Screenshot application OpenMetaData: création d'équipes](images/omd_equipes.png)

*Left-1st-sidebar: Paramètres > Gestion des utilisateurs et des équipes > Équipes*

Notes: 
* Le premier niveau est l'organisation (une seule possible)

#### Création des utilisateurs
![Screenshot application OpenMetaData: création des utilisateurs](images/omd_utilisateurs.png)

*Left-1st-sidebar: Paramètres > Gestion des utilisateurs et des équipes > Utilisateurs*

Notes:
* Si les rôles et les parsonnages n'ont pas encore été crée, ils peuvent être ajoutés après coup.
* Création d'administrateur possible

#### Création d'un champ d'étiquette
![Screenshot application OpenMetaData: création d'un champ d'étiquette](images/omd_champ_etiquettes.png)

Left-1st-sidebar: Gouverner > Classification > Left-2nd-sidebar: Ajouter une classification > Remplir les champs

Notes:
* Si un domaine et une équipe n'ont pas encore été créée, ils pourront être ajouté après coup

#### Création d'un glossaire
![Screenshot application OpenMetaData: création d'un glossaire](images/omd_glossaire.png)

Left-1st-sidebar: Gouverner > Glossaire > Left-2nd-sidebar: Ajouter un glossaire > Remplir les champs

Notes:
* Si un champ d'étiquettes n'est pas encore défini, les étiquettes pourront être ajoutées après coup

#### Création d'un service Storage S3 minIo
![Screenshot application OpenMetaData: création d'un service de stockage](images/omd_service_stockage.png)

Left-1st-sidebar: Paramètres > Services > Stockages > Ajouter un service

* Type de service: S3
* access key & secret key: Voir le [.env] file
* Endpoint URL: http://minio:9000
* Client URL: http://minio:9001

##### Création de manifest pour guider openmetadata dans l'extraction des métadonnées

* Schéma JSON: https://github.com/open-metadata/OpenMetadata/blob/main/openmetadata-spec/src/main/resources/json/schema/metadataIngestion/storage/containerMetadataConfig.json

* Exemple: https://docs.open-metadata.org/v1.12.x/connectors/storage

* Voir: [openmetadata/manifests]

##### Alternative: création d'un service database datalake en config S3

Alternative suggérée par Harley et Jawad

#### Création d'un service pipeline airflow
![Screenshot application OpenMetaData: création d'un service pipeline](images/omd_service_pipeline.png)

Left-1st-sidebar: Paramètres > Services > Pipeline > Ajouter un service

* Type de service: Airflow
* host port: http://data-lake-iot-industry-airflow-apiserver-1:8080
* username & password: airflow & airflow


#### Création du lignage
![Screenshot application OpenMetaData: création d'un lignage](images/omd_lignage.png)

Depuis la page d'un conteneur > onglet: Lignage


#### Création du produit de données Production

*Left-1st-sidebar: Data Marketplace > Domaines > Ajouter un domaine > Remplir les champs*

Notes:
* Si un champ d'étiquettes, un glossaire et une équipe n'ont pas encore été créée, ils pourront être ajouté après coup

---

## 🖥️​ Interfaces utilisateurs/administrateurs

Différentes interfaces sont disponibles lorsque les conteneurs dockers sont actifs.

### 🖥️ MinIO & Airflow

* Visitez http://localhost:9001
* Connexions possibles (voir [./.env] file pour les mdp factices)
  * admin
  * data-engineer
  * data-analyst
* Visitez http://localhost:8080
* Connexion possible:
  * airflow (mdp airflow)

### 🖥️ OpenMetaData & Airflow

* Visitez http://localhost:8585
* Connexion possible 
  * cesar.gattano@gmail.com (mdp réel Al**...)
  * admin@open-metadata.org (mdp admin)
* Visitez http://localhost:8081
* Connexion possible:
  * admin (mdp admin)

---

## 💡​ Liens utiles

Voici une liste de lien ayant été jugé utile lors de ce projet

### 💡 minIO

* Introductory tutorial: https://blog.stephane-robert.info/docs/services/stockage/minio/
* https://www.reddit.com/r/selfhosted/comments/1svxsx1/minio_repository_was_archived_on_apr_25_2026/?utm_source=chatgpt.com
* https://blog.elest.io/rustfs-vs-seaweedfs-vs-garage-which-minio-alternative-should-you-pick/
* About policies: https://oneuptime.com/blog/post/2026-01-27-minio-bucket-policies/view
* About policies for anonymous request: https://docs.min.io/aistor/reference/cli/mc-anonymous/
* About object lifecycle management: https://docs.min.io/aistor/administration/object-lifecycle-management/


Note: minIO n'est plus maintenu dans sa version open-source. La communauté semble même aller jusqu'à dire que certaines fonctionnalités essentielles ont été supprimées volontairement et que la dernière version ne serait pas celle qui a le plus de valeur.

#### Alternative: Ceph

* https://blog.stephane-robert.info/docs/services/stockage/ceph/

#### Alternative: Seaweed

* https://blog.stephane-robert.info/docs/services/stockage/seaweedfs/

#### Alternative: Garage

* https://blog.stephane-robert.info/docs/services/stockage/garage/
* https://garagehq.deuxfleurs.fr/

### 💡 quay.io

* https://blog.stephane-robert.info/docs/conteneurs/registres/quay-io/

### 💡 boto3

* https://docs.aws.amazon.com/boto3/latest/guide/s3-uploading-files.html
* https://www.akabi.eu/how-python-developers-can-simulate-aws-s3-locally-with-minio/

### 💡 PySpark

* Configuration of Spark session for minIO: https://blog.stackademic.com/create-your-local-object-storage-with-minio-pyspark-and-delta-lake-48157309bb94


### 💡 OpenMetaData

* https://docs.open-metadata.org/v1.12.x/quick-start/getting-started

#### Domaines et data products

* https://docs.open-metadata.org/v1.12.x/how-to-guides/data-governance/domains-&-data-products


### 💡 Authentification IAM

* https://blog.stephane-robert.info/docs/services/identite/fondamentaux/bases-iam/

---

## 🗓️ Logbook

### 📅 Day 1
* Download data from: https://zenodo.org/records/15277168
* Explore the data: `src/explore.ipynb`
* Data architecture modelisation: `diagrams/DB_schema.drawio`
  - Création de clé générique unique pour chaque table pour assurer la traçabilité des données
* Discovering minIO and alternatives: https://blog.stephane-robert.info/docs/services/stockage/minio/ (see other useful links)
  - minIO community étant archivé, je vais tout de même utiliser minIO pour ce projet.
  - Pour le projet fil rouge, je me pencherai sur garage à la place.

### 📅 Day 2
* Create docker compose for minIO
  - image from quay.io (redHat): https://quay.io/repository/
  - tried to follow tutorial: https://quay.io/tutorial/ but stucked on step 4 waiting for push while push was done...
  - Must login before pulling the image quay.io/minio/minio: `docker login quay.io`
* Premier essai avec minIO: https://blog.stephane-robert.info/docs/services/stockage/minio
  - Possibilité de démarrage automatique : https://blog.stephane-robert.info/docs/services/stockage/minio/#démarrage-en-tant-que-service
  - Installation minIO CLI en local
  - Configuration d'un conteneur minio-mc avec shell attaché (plus propre)
  - Création d'un alias pour le serveur : https://blog.stephane-robert.info/docs/services/stockage/minio/#configuration-dun-alias
* Creation des buckets raw, staging, curated, archive
* Creation des users data-engineer, data-analyst
* Creation des policies pour ces users: `./minio/policies/*`
* Upload des 5 fichiers csv dans un bucket S3: `./src/upload_raw_files.py`
  - Create a python script with boto3: https://www.akabi.eu/how-python-developers-can-simulate-aws-s3-locally-with-minio/
 
### 📅 Day 3
* Vérification de l'intégrité des fichiers envoyés via hashlib.md5
* Mise en place des conteneurs airflow (repris du brief ReseauAzur)
* Test de DAGs tutoriels
* Mise en place du premier DAG raw -> staging

### 📅 Day 4
* Finalisation du DAG raw -> staging
  * Tache 1 (parallèles)
    * Transformation des données (colonnes lower case, timestamp en datetime, elapsedTime présent optionel, label -> isAnomaly (bool), ajout uuid et production_line)
    * Sauvegarde temporaire en fichiers parquets
  * Tache 2
    * Union des 5 fichiers
    * partition year=/month=
    * Sauvegarde en fichiers parquets
* Explorateur de la couche staging via pySpark: `.src/inspect_staging.ipynb`
  * La configuration a demandé la prise en compte des JAR-files `./jar/hadoop-aws-3.4.2.jar` et `./jar/bundle-2.29.52.jar` pour exécuter lire les fichiers parquet sur le serveur minIO
* Mise en place du second DAG staging -> curated
  * Exécution mois-par-mois
  * Tache 1
    * Création d'une dimension temps à partir des timestamps
    * partition year=/month= conservée
    * Sauvegarde en fichier parquet
  * Tache 2
    * Mise à jour de la dimension production_line à partir des production_lines
    * Fichier unique
    * Sauvegarde en fichier parquet
  * Tache 3
    * Copie du fichier parquer
    * partition yaer=/month= conservée
    * Sauvegarde en fichier parquet

### 📅 Day 5
* Add constraints 
  * Task 1: in first DAG for each column
    * Check unique columns
    * Check non-null columns
    * Check positive columns
  * Task 2: search if constriants can be stored in parquet file
    * No, constraints cannot be stored in parquet file
    * Better to check validity just before storing data in parquet files
  * Task 3: in second DAG, for dim_time
    * Check non-null columns
    * Checl positive columns
    * Control types of each column for saving memory
* Check file existence in bucket
  * When getting object via boto3 get method, check for NoSuchKey error to report a comprehensive error log
* Set-up openmetadata
  * Task 1: Introduce to openmetadata
    * Get started: https://docs.open-metadata.org/v1.13.x/quick-start
    * Download the docker compose file and integrate it to the existing one
  * Task 2: Solve conflict on port numbers with existing service
  * Task 3: Connect to minio
    * Connexion de l'admin atm
    * Region: `us-east-1` (minIO ignore ce champ mais il est obligatoire pour openmetadata)
    * Note: GetMetrics fail: semble normal avec minIO car basé sur une API AWS CloudWatch qui minIO ne reproduit pas.

### 📅 Day 6:
* Creation of a context in openmetadata
  * create domains
  * create teams
  * create users
  * create a glossary
* Creation of a service > storage > S3 to connect the Data Lake
  * Alternative solution (Jawad/Harley): service > database > datalake > configS3
  * Advantage, do not need the next step
* Creation of data manifests for openmetadata for each bucket
  * See [openmetadata/manifests], openmetadata.json files
* Execute Metadata Agent in openmetadata to discover metadata in ingest them in OpenMetaData
* Hand-writing for descriptions, owners, tiers, statement (Bronze-Silver-Gold)

### 📅 Day 7
* Writing report in Latex

### 📅 Day 8
* Writing report in Latex
* Object lifecycle
  * Mise en place des durées de vie avec `mc ilm rule`
* Archivage
  * Mise en place d'un DAG airflow dédié
  * Une solution simple via mc n'a pas été trouvé car le bucket archive est dans le même cluster minio
* Finalisation du README.md

