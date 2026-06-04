# Data Lake: IoT for industry

## ℹ️ Status
2026 Jun 02: Started (Simplon brief)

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

### Aide vocabulaire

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

### Création des fichiers environnements

* Copier-coller le template du fichier environnement `.env` et adaptez-le à votre convenance:
```bash
cp .env.example .env
```

* Note: pour donner une valeur à AIRFLOW_UID
```bash
echo -e "AIRFLOW_UID=$(id -u)" >> .env
```
  

### Création des répertoires git-ignorés

```bash
mkdir -p ./dags ./logs ./plugins ./config ./data
echo -e "AIRFLOW_UID=$(id -u)" >> .env
```




### Lancer les conteneurs

* `docker-compose.yaml`
```bash
docker compose up -d
```

*Note: il est possible d'attacher le conteneur `minio-mc` pour accéder au CLI minio*

### Mise en place des buckets dans le serveur minio

* Dans un terminal attaché au conteneur `minio-mc`:
  * Lancer le script `/scripts/setup.sh`
    * Crée les buckets
    * Crée les utilisateurs
    * Crée les politiques et les attache aux utilisateurs
```bash
chmod u+x scripts/setup.sh
./scripts/setup.sh
```

### Téléchargement vers le serveur minio des fichiers sources
* Télécharger localement les fichiers sources dans `./data/download`
  * https://zenodo.org/records/15277168
* Lancer le script `./src/upload_raw_files.py`
```bash
python ./src/upload_raw_files.py
```

---

## 💻​ UI Interface

* Visitez http://localhost:9001
* Connexions possibles:
  * admin
  * data-engineer
  * data-analyst

---

## 💡​ Useful links

### minIO

* Introductory tutorial: https://blog.stephane-robert.info/docs/services/stockage/minio/
* https://www.reddit.com/r/selfhosted/comments/1svxsx1/minio_repository_was_archived_on_apr_25_2026/?utm_source=chatgpt.com
* https://blog.elest.io/rustfs-vs-seaweedfs-vs-garage-which-minio-alternative-should-you-pick/
* About policies: https://oneuptime.com/blog/post/2026-01-27-minio-bucket-policies/view
* About policies for anonymous request: https://docs.min.io/aistor/reference/cli/mc-anonymous/


Note: minIO n'est plus maintenu dans sa version open-source. La communauté semble même aller jusqu'à dire que certaines fonctionnalités essentielles ont été supprimées volontairement et que la dernière version ne serait pas celle qui a le plus de valeur.

#### Alternative: Ceph

* https://blog.stephane-robert.info/docs/services/stockage/ceph/

#### Alternative: Seaweed

* https://blog.stephane-robert.info/docs/services/stockage/seaweedfs/

#### Alternative: Garage

* https://blog.stephane-robert.info/docs/services/stockage/garage/
* https://garagehq.deuxfleurs.fr/

### quay.io

* https://blog.stephane-robert.info/docs/conteneurs/registres/quay-io/

### boto3

* https://docs.aws.amazon.com/boto3/latest/guide/s3-uploading-files.html
* https://www.akabi.eu/how-python-developers-can-simulate-aws-s3-locally-with-minio/


---

## 📔​ Logbook

### Day 1
* Download data from: https://zenodo.org/records/15277168
* Explore the data: `src/explore.ipynb`
* Data architecture modelisation: `diagrams/DB_schema.drawio`
  - Création de clé générique unique pour chaque table pour assurer la traçabilité des données
* Discovering minIO and alternatives: https://blog.stephane-robert.info/docs/services/stockage/minio/ (see other useful links)
  - minIO community étant archivé, je vais tout de même utiliser minIO pour ce projet.
  - Pour le projet fil rouge, je me pencherai sur garage à la place.

### Day 2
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

### Day 3
* Vérification de l'intégrité des fichiers envoyés via hashlib.md5