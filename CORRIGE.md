# TP Kafka : météo en temps réel – corrigé expliqué

Ce corrigé part du projet fourni **kafka-meteo** (Kafka + Spark + HDFS + Jupyter dans Docker).
Tous les scripts sont dans **`work/tp/`**, un fichier par exercice (`ex01_…`, `ex02_…`, …).

> **Comment a-t-il été testé ?** Toute la chaîne a tourné de bout en bout dans les vrais conteneurs
> (Kafka 3.9, Spark 3.5.0, HDFS 3.2.1). Une seule différence : depuis ma machine de test, le site
> open-meteo.com n'était pas joignable, donc l'API a été remplacée par un **faux serveur qui renvoie
> des réponses au même format**. Les chiffres montrés ici sont donc inventés ; chez toi, avec Internet,
> les scripts appellent la vraie API.

---

## 0. Vue d'ensemble : qu'est-ce qu'on construit ?

```
                 (ex 3, 6)                    (ex 4)                         (ex 7)
API Open-Meteo ──► producteur ──► [weather_stream] ──► Spark ──► [weather_transformed] ──► consommateur ──► HDFS alerts.json ──► graphiques (ex 8)
                                                                      │         │
                                                                      │         └──► Spark : agrégats par fenêtre (ex 5)
                                                                      └──► Spark : anomalies (ex 13) ──► [weather_anomalies] + HDFS
API archive (10 ans) ──► [weather_history_raw] ──► HDFS ──► Spark : records (ex 10), profils saisonniers (ex 11, 12)
                                                                                       ▲
                                                               (référence pour ex 13) ─┘
Frontend web (ex 14) : lit Kafka + HDFS et affiche tout.
```

Le vocabulaire à connaître :

| Mot | Ce que c'est |
|---|---|
| **Topic** | Une "file" de messages dans Kafka, identifiée par un nom (`weather_stream`). |
| **Producteur** | Programme qui **écrit** des messages dans un topic. |
| **Consommateur** | Programme qui **lit** les messages d'un topic. |
| **Partition** | Un topic est découpé en morceaux (ici 3). Les messages qui ont la même **clé** (ex : la ville) vont toujours dans la même partition, donc restent dans l'ordre. |
| **Offset** | Le numéro d'un message dans sa partition. Kafka retient jusqu'où chaque **groupe de consommateurs** a lu. |
| **Spark Structured Streaming** | Spark qui traite un flux "à l'infini", par petits paquets (micro-batches). |
| **HDFS** | Le système de fichiers distribué de Hadoop. On y range les fichiers comme sur un disque, mais via le réseau. |

---

## Démarrer l'environnement

1. Dans le dossier `kafka-meteo` : `docker compose up -d --build` (la 1re fois ~5 min).
2. Ouvrir JupyterLab : <http://localhost:8888>, puis **File → New → Terminal**.
3. Dans ce terminal : `cd ~/work/tp`

**Toutes les commandes `python …` et `spark-submit …` ci-dessous se lancent dans ce terminal Jupyter.**
Comme beaucoup de programmes tournent en continu (producteurs, Spark…), ouvre **un terminal par programme**.

> **Pourquoi `spark-submit` et pas `python` pour les scripts Spark ?** Dans ce conteneur, le module
> `pyspark` n'est pas visible par un simple `python`. `spark-submit` lance Python avec Spark déjà
> branché (et charge le connecteur Kafka défini dans le Dockerfile).

**Deux petites modifications du projet de départ** (déjà faites dans le zip) :

- `hadoop.env` : `dfs.replication=1` et pas de remplacement de datanode. Sans ça, ajouter des lignes à
  un fichier HDFS existant (ex 7 et 13) échoue, car il n'y a qu'**un seul** datanode alors que HDFS veut
  3 copies par défaut. *(Si HDFS tournait déjà avant : `docker compose down -v` puis `up -d` pour repartir propre.)*
- `docker/Dockerfile` + `docker-compose.yml` : installation de `streamlit` et ouverture du port 8501
  pour le frontend de l'exercice 14.

---

## Exercice 1 – Créer le topic `weather_stream` et envoyer un message

**Ce qu'il fallait faire :** créer un topic, puis y écrire un message JSON fixe.

**Comment :** Kafka fournit des outils en ligne de commande dans le conteneur `kafka`
(`/opt/kafka/bin/`). Sur ton PC, dans le dossier `kafka-meteo` :

```bash
# Créer le topic : 3 partitions, 1 seule copie (on n'a qu'un broker)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --create --topic weather_stream --partitions 3 --replication-factor 1

# Vérifier
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list

# Envoyer le message (le producteur "console" lit ce qu'on lui donne en entrée)
echo '{"msg": "Hello Kafka"}' | docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:9092 --topic weather_stream
```

Le script `ex01_kafka_commands.sh` fait tout ça d'un coup (il crée aussi les autres topics du TP)
et relit le topic pour vérifier. Le message `TimeoutException` à la fin est normal : c'est juste le
lecteur qui s'arrête au bout de 5 s.

**Version Python** (`ex01_producer_static.py`) :

```python
producer = json_producer()                     # KafkaProducer qui convertit les dict en JSON
metadata = producer.send("weather_stream", value={"msg": "Hello Kafka"}).get(timeout=10)
print(metadata.partition, metadata.offset)     # où Kafka a rangé le message
```

`send()` est **asynchrone** : il met le message dans un tampon et rend la main tout de suite.
`.get()` attend que Kafka confirme la réception.

Résultat obtenu : `Message envoyé sur kafka:9092 -> topic=weather_stream partition=1 offset=1`

---

## Exercice 2 – Un consommateur qui lit le topic passé en argument

**Ce qu'il fallait faire :** un script Python `consumer.py <topic>` qui affiche les messages dès qu'ils arrivent.

**Comment :** `argparse` lit le nom du topic, `KafkaConsumer` s'abonne, et une boucle `for msg in consumer`
attend les messages (elle est **bloquante** : elle ne se termine jamais, c'est voulu).

```bash
python ex02_consumer.py weather_stream                    # seulement les nouveaux messages
python ex02_consumer.py weather_stream --from-beginning   # aussi les anciens
```

Point clé : `auto_offset_reset="latest"` (défaut) = on ne lit que ce qui arrive après le lancement ;
`"earliest"` = on relit depuis le début du topic.

Résultat obtenu :

```
En écoute sur le topic 'weather_stream'… (Ctrl+C pour arrêter)
[10:57:23] partition=2 offset=2 key=Marseille
    {"latitude": 43.29695, "longitude": 5.38107, "current_weather": {"time": "2026-12-15T10:57", "temperature": 23.5, "windspeed": 13.6, ...}, "city": "Marseille", "country": "France"}
```

---

## Exercice 3 – Producteur `current_weather` (API Open-Meteo)

**Ce qu'il fallait faire :** un producteur qui reçoit une latitude et une longitude, appelle l'API météo
et envoie la réponse dans `weather_stream`.

**Comment :** l'API s'appelle avec une simple requête HTTP :

```
https://api.open-meteo.com/v1/forecast?latitude=48.85&longitude=2.35&current_weather=true
```

Elle renvoie un JSON dont la partie utile est :

```json
"current_weather": {"time": "2025-09-23T15:00", "temperature": 18.2, "windspeed": 12.6,
                    "winddirection": 240, "weathercode": 3, "is_day": 1}
```

Le script interroge l'API **en boucle** (toutes les 60 s par défaut) et envoie chaque réponse :

```bash
python ex03_current_weather.py 48.8566 2.3522               # Paris
python ex03_current_weather.py 48.8566 2.3522 --interval 10 --once
```

⚠️ **Piège :** l'API donne le vent en **km/h**, alors que les seuils de l'exercice 4 sont en **m/s**.
On convertit à l'étape Spark (÷ 3,6). Autre point : Open-Meteo ne met à jour la mesure "actuelle"
que tous les quarts d'heure, donc plusieurs messages d'affilée peuvent être identiques.

---

## Exercice 4 – Transformer le flux avec Spark et calculer les alertes

**Ce qu'il fallait faire :** lire `weather_stream` en continu avec Spark, calculer les niveaux d'alerte,
ajouter `event_time`, `temperature`, `windspeed`, `wind_alert_level`, `heat_alert_level`, et écrire le
résultat dans un nouveau topic `weather_transformed`.

**Comment (`ex04_spark_transform.py`), en 5 étapes :**

1. **Lire Kafka** : `spark.readStream.format("kafka")…` donne une table avec une colonne `value` (des octets).
2. **Décoder le JSON** avec `from_json(value, SCHEMA)` : on décrit à Spark la forme du message (le *schéma*).
   On filtre les messages qui ne sont pas de la météo (le `{"msg": "Hello Kafka"}` de l'exercice 1).
3. **Créer les colonnes** :

   ```python
   .withColumn("event_time", F.to_timestamp("current_weather.time", "yyyy-MM-dd'T'HH:mm"))
   .withColumn("windspeed", F.round(F.col("current_weather.windspeed") / 3.6, 2))   # km/h -> m/s
   .withColumn("wind_alert_level", F.when(col < 10, "level_0").when(col <= 20, "level_1").otherwise("level_2"))
   ```

   | | level_0 | level_1 | level_2 |
   |---|---|---|---|
   | Vent (m/s) | < 10 | 10 à 20 | > 20 |
   | Température (°C) | < 25 | 25 à 35 | > 35 |

4. **Écrire dans Kafka** : Kafka attend une colonne `key` (ici la ville) et une colonne `value`
   (le JSON, fabriqué avec `to_json(struct(...))`).
5. **Checkpoint** (`checkpointLocation`) : Spark y note jusqu'où il a lu. Si on arrête et relance le
   job, il reprend au bon endroit, sans doublon ni perte.

```bash
spark-submit ex04_spark_transform.py
```

Résultat obtenu (affichage console de chaque micro-batch) :

```
+-------------------+---------+-------+-----------+---------+----------------+----------------+
|event_time         |city     |country|temperature|windspeed|wind_alert_level|heat_alert_level|
+-------------------+---------+-------+-----------+---------+----------------+----------------+
|2026-12-15 11:00:00|Madrid   |Espagne|27.9       |0.14     |level_0         |level_1         |
|2026-12-15 11:00:00|Paris    |France |11.9       |20.19    |level_2         |level_0         |
+-------------------+---------+-------+-----------+---------+----------------+----------------+
```

---

## Exercice 5 – Agrégats en temps réel sur une fenêtre glissante

**Ce qu'il fallait faire :** sur `weather_transformed`, calculer par fenêtre de temps : nombre d'alertes
level_1/level_2 par type, moyenne/min/max de température, nombre d'alertes par ville ou pays.

**Comment (`ex05_spark_aggregates.py`) :**

- **Fenêtre glissante** : `F.window("event_time", "5 minutes", "1 minute")` = des fenêtres de 5 min qui
  démarrent toutes les minutes (donc qui se chevauchent : une mesure compte dans 5 fenêtres).
  Une fenêtre **fixe** serait `F.window("event_time", "5 minutes")`.
- **Watermark** : `withWatermark("event_time", "10 minutes")` dit à Spark d'ignorer les données en retard
  de plus de 10 min ; sans ça il garderait toutes les fenêtres en mémoire pour toujours.
- Pour compter les alertes "par type", on transforme chaque mesure en **2 lignes** (une "wind", une "heat")
  avec `explode`, puis `groupBy(fenêtre, type, niveau).count()`.
- Les 3 résultats s'affichent dans la console en mode `update` (on réaffiche les fenêtres qui ont changé).

```bash
spark-submit ex05_spark_aggregates.py                                  # 5 min, glisse de 1 min
spark-submit ex05_spark_aggregates.py --window "1 minute" --slide "30 seconds"
```

Résultat obtenu (extrait) :

```
|window                                    |alert_type|level  |nb_alertes|
|{2026-12-15 10:59:00, 2026-12-15 11:04:00}|wind      |level_1|35        |
|{2026-12-15 10:59:00, 2026-12-15 11:04:00}|heat      |level_1|14        |
|{2026-12-15 10:59:00, 2026-12-15 11:04:00}|wind      |level_2|5         |

|window                                    |country|city     |nb_alertes_total|
|{2026-12-15 10:58:00, 2026-12-15 11:03:00}|France |Marseille|21              |
|{2026-12-15 10:59:00, 2026-12-15 11:04:00}|Espagne|Madrid   |15              |
```

---

## Exercice 6 – Producteur avec ville et pays

**Ce qu'il fallait faire :** au lieu de lat/lon, on passe `Paris France`. Chaque message doit contenir
la ville et le pays (pour ranger les fichiers par pays/ville dans HDFS et agréger par région).

**Comment :**

1. `geocoding.py` appelle l'API de géocodage :
   `https://geocoding-api.open-meteo.com/v1/search?name=Paris&language=fr`.
   Elle renvoie **plusieurs** Paris (France, Texas…) ; on garde le premier dont le pays (ou le code
   "FR") correspond à celui demandé.
2. On réutilise la fonction de l'exercice 3 avec les coordonnées trouvées.
3. On ajoute `city`, `country`, `country_code` au message, et on envoie avec **clé = ville**.

```bash
python ex06_current_weather_city.py Paris France
python ex06_current_weather_city.py Marseille FR --interval 30
python ex06_current_weather_city.py Madrid Espagne
```

Spark (ex 4) récupère déjà `city` et `country` s'ils sont présents ; sinon il met `"unknown"`.

---

## Exercice 7 – Ranger les alertes dans HDFS

**Ce qu'il fallait faire :** un consommateur de `weather_transformed` qui écrit dans
`/hdfs-data/{country}/{city}/alerts.json`.

**Comment (`ex07_hdfs_consumer.py`) :**

- On parle à HDFS avec la librairie Python `hdfs` (protocole **WebHDFS**, http://namenode:9870).
- Format **JSON Lines** : un objet JSON par ligne. C'est le format idéal pour **ajouter** des lignes à la
  fin d'un fichier (`append=True`), et Spark/pandas savent le relire.
- Pour ne pas faire un appel HDFS par message, on **met en tampon** et on écrit tous les 20 messages
  ou toutes les 10 secondes.
- `group_id="hdfs-writer"` : Kafka retient où ce consommateur s'est arrêté ; au redémarrage il reprend là.

**Choix d'interprétation :** on garde **toutes** les mesures (même level_0), car chacune porte ses
niveaux d'alerte et l'exercice 8 a besoin de tout l'historique (courbes de température). Avec
`--only-alerts`, on ne garde que les mesures avec au moins un level_1 ou level_2.

```bash
python ex07_hdfs_consumer.py
```

Vérification : `docker exec namenode hdfs dfs -ls -R /hdfs-data` ou l'onglet *Utilities → Browse* de
<http://localhost:9870>.

```
/hdfs-data/Espagne/Madrid/alerts.json
/hdfs-data/France/Marseille/alerts.json
/hdfs-data/France/Paris/alerts.json
```

---

## Exercice 8 – Visualisations à partir de HDFS

**Ce qu'il fallait faire :** relire les fichiers HDFS et tracer 4 graphiques.

**Comment (`ex08_visualisation.py`) :** on parcourt HDFS (`client.walk`) pour trouver tous les
`alerts.json`, on charge tout dans un DataFrame **pandas**, puis :

| Graphique | Calcul |
|---|---|
| Température dans le temps | une courbe par ville (`groupby("city")`) |
| Vent dans le temps | idem avec `windspeed` |
| Alertes par niveau | `value_counts()` de `wind_alert_level` et `heat_alert_level` |
| Code météo le plus fréquent par pays | `groupby(["country","weathercode"]).size()`, puis on garde le max par pays ; le code (ex : 3) est traduit en texte ("Couvert") |

```bash
python ex08_visualisation.py        # images dans work/figures/
```

FIGURES_EX08

---

## Exercice 9 – 10 ans d'historique

**Ce qu'il fallait faire :** télécharger 10 ans de météo d'une ville avec l'API archive, passer par
Kafka, puis sauvegarder dans HDFS.

**Interprétation :** l'énoncé mélange un chemin HDFS et Kafka. On a fait : topic Kafka
**`weather_history_raw`**, puis copie dans HDFS sous `/hdfs-data/{country}/{city}/weather_history_raw/history.json`.

**Comment :**

1. `ex09_history_producer.py` appelle
   `https://archive-api.open-meteo.com/v1/archive?latitude=…&start_date=2015-01-01&end_date=2024-12-31&daily=temperature_2m_max,temperature_2m_min,temperature_2m_mean,precipitation_sum,wind_speed_10m_max,wind_gusts_10m_max,weather_code&wind_speed_unit=ms`
   (une valeur par **jour** ; vent directement en m/s). La réponse est "en colonnes"
   (`{"time": [...], "temperature_2m_max": [...]}`) : on la transforme en **un message par jour**.
2. `ex09_history_to_hdfs.py` relit le topic depuis le début, regroupe par ville et écrit un fichier par ville.
   Il s'arrête tout seul après 10 s sans nouveau message (c'est un chargement ponctuel, pas un flux).

```bash
python ex09_history_producer.py Paris France
python ex09_history_producer.py Marseille France
python ex09_history_producer.py Madrid Espagne
python ex09_history_to_hdfs.py
```

Résultat : `3653 jours envoyés dans weather_history_raw pour Paris (2015-01-01 -> 2024-12-31)` puis
`Paris : 3653 jours écrits dans /hdfs-data/France/Paris/weather_history_raw/history.json`.

---

## Exercice 10 – Records climatiques

**Ce qu'il fallait faire :** un job Spark qui trouve pour chaque ville le jour le plus chaud, le plus froid,
la plus forte rafale et la période la plus pluvieuse, puis les envoie dans Kafka.

**Comment (`ex10_records.py`) :**

- Spark lit **toutes les villes d'un coup** grâce au joker : `hdfs://namenode:9000/hdfs-data/*/*/weather_history_raw/history.json`.
- Pour trouver "la ligne du max" (et pas seulement la valeur max), on utilise une **fonction de fenêtre** :
  `row_number()` sur les jours de chaque ville triés par température décroissante, puis on garde le rang 1.
- **"Période la plus pluvieuse"** (interprétation) : on donne le **mois** le plus pluvieux (somme des
  pluies par année-mois) et, en bonus, les **7 jours consécutifs** les plus pluvieux (somme glissante
  `rowsBetween(-6, 0)`).
- Sortie : un message par ville dans le topic **`weather_records`** + copie dans
  `/hdfs-data/{country}/{city}/weather_records/records.json`.

```bash
spark-submit ex10_records.py
```

Résultat obtenu (données simulées) :

```
 city              | Paris
 hottest_temp      | 35.5        hottest_day  | 2019-06-08
 coldest_temp      | -14.0       coldest_day  | 2023-01-05
 max_gust_ms       | 29.8        max_gust_day | 2016-10-10
 rainiest_month    | 2021-01     rainiest_month_mm | 97.7
 rainiest_7d_start | 2016-11-18  rainiest_7d_mm    | 51.0
```

---

## Exercice 11 – Profils saisonniers

**Ce qu'il fallait faire :** pour chaque ville et chaque mois (janvier à décembre, toutes années
confondues) : température moyenne, vent moyen, probabilité d'alerte.

**Comment (`ex11_seasonal_profile.py`) :**

- `groupBy("country", "city", "month")` avec `avg(...)`.
- **Probabilité d'alerte** : pour chaque jour on met 1 s'il y a une alerte level_1/level_2 (vent sur
  `wind_speed_10m_max`, chaleur sur `temperature_2m_max`, mêmes seuils qu'à l'ex 4), sinon 0.
  **La moyenne d'une colonne de 0 et de 1, c'est la proportion de 1** = la probabilité.
- Sortie : `/hdfs-data/{country}/{city}/seasonal_profile/profile.json` (12 lignes, une par mois).

```bash
spark-submit ex11_seasonal_profile.py
```

```
|country|city  |month|nb_days|temp_mean|wind_mean|alert_probability|
|Espagne|Madrid|1    |310    |7.11     |5.91     |0.097            |
|Espagne|Madrid|7    |310    |24.75    |5.88     |0.971            |
```

---

## Exercice 12 – Valider et enrichir les profils

**Ce qu'il fallait faire :** vérifier les profils (12 mois, pas de trou, valeurs réalistes), ajouter
écart-type, min, max, médiane, Q25, Q75, et sauvegarder sous `.../seasonal_profile_enriched/{year}/profile.json`.

**Comment (`ex12_enrich_profile.py`) :**

- **Valeurs réalistes** : température entre **-50** et +60 °C (l'énoncé écrit "50°C", il manque
  évidemment le signe moins), vent entre 0 et 60 m/s. Une valeur hors plage est comptée puis retirée.
- **Complétude** : `countDistinct("month")` doit valoir 12 ; on liste aussi les mois avec des jours
  sans valeur. Chaque ligne reçoit `is_valid` (vrai/faux) et `issues` (la liste des problèmes).
- **Dispersion** : `stddev`, `min`, `max`. **Quantiles** : `percentile_approx(col, [0.25, 0.5, 0.75])`
  donne Q25, médiane, Q75 en une fois.
- **Interprétation de `{year}`** : un profil par **année de données** (2015 … 2024), plus un profil
  sur **toute la décennie** dans `all_years/` : c'est lui qui sert de référence à l'exercice 13.

```bash
spark-submit ex12_enrich_profile.py
```

```
|city     |month|temp_mean|temp_std|temp_min|temp_q25|temp_median|temp_q75|temp_max|wind_mean|wind_std|is_valid|
|Marseille|    9|    19.31|     3.2|    10.3|    17.1|       19.4|    21.2|    27.1|      6.1|    2.67|    true|
```

---

## Exercice 13 – Détection d'anomalies (batch vs temps réel)

**Ce qu'il fallait faire :** comparer chaque mesure temps réel à la "normale" historique du même mois,
et publier les anomalies dans Kafka (`weather_anomalies`) et dans HDFS.

**Comment (`ex13_anomalies.py`) :**

1. **Batch** : on charge les profils `all_years` depuis HDFS (une petite table statique).
2. **Speed** : on lit `weather_transformed` en streaming et on ajoute `month = month(event_time)`.
3. **Jointure flux + table statique** sur la clé `{country, city, month}` : chaque mesure récupère
   `temp_mean`, `wind_mean`, `wind_std`, `alert_probability`.
4. **Règles :**

   | Variable | Anomalie si… | anomaly_type |
   |---|---|---|
   | température | écart avec `temp_mean` > 5 °C | `heat_wave` (plus chaud) / `cold_wave` (plus froid) |
   | vent | vent > `wind_mean` + 2 × `wind_std` | `wind_storm` |
   | fréquence d'alertes | sur 1 h, la part de mesures en alerte s'écarte de plus de 0,3 de `alert_probability` | `alert_frequency_high` / `_low` |

   La 3e règle a besoin de **plusieurs** mesures : c'est une agrégation par fenêtre d'1 h, dans une
   2e requête de streaming.
5. **Publication** avec `foreachBatch` : à chaque micro-batch on obtient un DataFrame normal, qu'on
   écrit dans Kafka **et** qu'on ajoute dans HDFS sous
   `/hdfs-data/{country}/{city}/anomalies/{year}/{month}/anomalies.json`.

Les messages ont la forme demandée :

```json
{"city":"Madrid","country":"Espagne","event_time":"2026-12-15T10:58:00Z","variable":"temperature",
 "observed_value":28.5,"expected_value":8.33,"is_anomaly":true,"anomaly_type":"heat_wave","threshold":"±5.0 °C"}
```

```bash
spark-submit ex13_anomalies.py
spark-submit ex13_anomalies.py --freq-window "5 minutes" --watermark "2 minutes"   # pour voir des résultats vite
```

⚠️ **Piège rencontré :** les deux requêtes écrivent parfois **en même temps** dans le même fichier HDFS,
or HDFS n'autorise qu'un écrivain à la fois (*lease*). D'où le verrou et les nouvelles tentatives dans
`hdfs_append_lines` (`common.py`).

À savoir pour l'oral : les comparaisons sont approximatives, car le temps réel donne une mesure
**instantanée** alors que l'historique donne des valeurs **journalières** (vent max du jour,
température moyenne du jour). C'est suffisant pour l'exercice.

---

## Exercice 14 – Frontend global (le 2e "exercice 13" de l'énoncé)

**Ce qu'il fallait faire :** une interface web qui regroupe toutes les visualisations.

**Comment :** avec **Streamlit**, une page web s'écrit en Python pur (`frontend/app.py`) :

- **Temps réel** : dernière mesure de chaque ville (lue dans Kafka), courbes température/vent,
  alertes par niveau, code météo le plus fréquent (lus dans HDFS, ex 7-8).
- **Historique** : tableau des records (ex 10), profil saisonnier de la ville choisie (ex 11), profil
  enrichi avec quartiles (ex 12).
- **Anomalies** : nombre par type et par ville, observé vs attendu (ex 13).

```bash
streamlit run frontend/app.py --server.port 8501 --server.address 0.0.0.0
```

puis ouvrir <http://localhost:8501>.

SCREENSHOTS_EX14

---

## Ordre de lancement complet (récapitulatif)

| Terminal | Commande | Reste ouvert ? |
|---|---|---|
| PC | `docker compose up -d --build` puis `bash work/tp/ex01_kafka_commands.sh` | non |
| 1 | `python ex06_current_weather_city.py Paris France --interval 30` | oui |
| 2 | `python ex06_current_weather_city.py Madrid Espagne --interval 30` | oui |
| 3 | `spark-submit ex04_spark_transform.py` | oui |
| 4 | `python ex02_consumer.py weather_transformed` (pour voir) | oui |
| 5 | `spark-submit ex05_spark_aggregates.py` | oui |
| 6 | `python ex07_hdfs_consumer.py` | oui |
| 7 | `python ex08_visualisation.py` | non |
| 7 | `python ex09_history_producer.py Paris France` (et Madrid Espagne) puis `python ex09_history_to_hdfs.py` | non |
| 7 | `spark-submit ex10_records.py`, `spark-submit ex11_seasonal_profile.py`, `spark-submit ex12_enrich_profile.py` | non |
| 8 | `spark-submit ex13_anomalies.py` | oui |
| 9 | `streamlit run frontend/app.py --server.port 8501 --server.address 0.0.0.0` | oui |

Pour l'exercice 13, il faut que les villes du temps réel aient aussi un historique (ex 9 à 12) :
utilise les mêmes villes partout.

**Si quelque chose bloque :**

- *Spark relit des vieux messages ou plante au redémarrage* : supprime son checkpoint
  (`rm -rf ~/work/checkpoints/ex04`).
- *Erreur HDFS "Failed to replace a bad datanode"* : `hadoop.env` n'a pas les deux lignes de
  réplication ; corrige puis `docker compose down -v && docker compose up -d`.
- *Le worker Spark n'a que 2 cœurs* : c'est pour ça que les scripts tournent par défaut en
  `local[2]` dans le conteneur Jupyter. Pour un job batch sur le cluster :
  `SPARK_MASTER=spark://spark-master:7077 spark-submit ex10_records.py`.

## Fichiers

| Fichier | Rôle |
|---|---|
| `common.py` | adresses (Kafka, HDFS, API), producteur/consommateur JSON, lecture/écriture HDFS, seuils d'alerte, codes météo |
| `spark_common.py` | session Spark, lecture Kafka, schéma de `weather_transformed`, lecture de l'historique |
| `geocoding.py` | ville + pays → latitude/longitude (ex 6) |
| `ex01_…` à `ex13_…` | un script par exercice |
| `frontend/app.py` | le frontend (ex 14) |
