# Administration cluster minIO

## Compte utilisateurs
* Root user
* Data engineer
* Data analyst

## Politique de droit d'accès

Les politiques d'accès donnent la responsabilité des données sur l'ensemble de la chaîne au data ingénieur, tandis que le data analyste n'a la vision que sur les données curées et les données archivées.

### Root user

* Tous les droits

### Data engineer

cf `policies/DataEngineerReadWrite.json`

* Lister les 4 buckets
* Ecriture/Lecture/Suppression sur les buckets raw, staging curated
* Ecriture/Lecture sur le bucket archive

### Data analyst

cf `policies/DataAnalystReadOnly.json`

* Lister les buckets curated, archive
* Lecture seule sur les buckets curated, archive

### Anonymous

cf `policies/AnonymousReadOnly.json`

Même droit que le data analyst


## Cycle de vie

Les cycles de vie se limitent à la la durée de vie des données sur chaque buckets avant d'être supprimé

### Raw, staging, curated

cf `lifecycles/ilm_rule_raw.json`, `lifecycles/ilm_rule_staging.json`, `lifecycles/ilm_rule_curated.json`

Durée de vie: 180 jours

### Archive

cf `lifecycles/ilm_rule_archive.json`

Durée de vie: 1095 jours
