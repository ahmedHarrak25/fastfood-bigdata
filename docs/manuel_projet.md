# Manuel du projet FastFood.ma (Big Data) — guide débutant

Ce document explique **ce que le projet demande**, **comment le lancer**, et **comment il fonctionne**, en partant de zéro (aucune base Big Data).

---

## 1) C'est quoi ce projet ?

### Le contexte
FastFood.ma est une plateforme fictive de livraison de repas (Casablanca, Rabat, Marrakech, Tanger).  
À chaque fois qu'une commande change d'état (créée, récupérée, livrée, annulée), un **événement** est produit.

Le but du projet est de construire un **pipeline de données** qui :
1. reçoit ces événements en continu,
2. les traite avec **Apache Spark**,
3. les stocke dans un **Data Lake** (MinIO),
4. calcule des indicateurs (chiffre d'affaires, top restaurants, taux d'annulation, etc.).

### Ce que le prof attend (en résumé)
- Un projet en binôme.
- Un environnement déployé avec **Docker Compose** (Kafka + Spark + MinIO + Jupyter).
- 6 parties (scripts PySpark), couvrant batch, SQL, graphes, streaming.
- Un dépôt Git + un rapport PDF (10 pages max) + des captures d'écran obligatoires.
- Une soutenance de 10 minutes avec démo.

**Jalons :**
- Jalon 1 : Parties 1 à 4 (batch/graphes) — 22/11/2026
- Jalon 2 : Parties 5 et 6 (streaming) + soutenance — 20/12/2026

---

## 2) Les notions de base (simplement)

### Les outils du projet
| Outil | Rôle simple | Dans ce projet |
|---|---|---|
| **Docker / Docker Compose** | Lance plusieurs "machines" logicielles (conteneurs) d'un coup | Démarre Kafka, Spark, MinIO, Jupyter avec une seule commande |
| **Kafka** | Boîte aux lettres / file de messages en temps réel | Reçoit les événements de commandes dans le topic `orders` (3 partitions) |
| **Apache Spark** | Moteur de calcul distribué (traite beaucoup de données vite) | Lit les données, calcule les KPI, fait du streaming |
| **MinIO** | Stockage de fichiers compatible S3 (comme un "cloud" local) | Contient le Data Lake `lake/` (bronze/silver/gold) |
| **JupyterLab** | Interface web pour lancer du code Python/PySpark | Sert à exécuter les scripts dans l'environnement prêt |
| **Delta Lake** | Format de table fiable au-dessus de fichiers Parquet | Stocke la couche Gold avec historique/versioning |
| **GraphFrames** | Librairie Spark pour analyser des graphes | Modélise clients ↔ restaurants |

### Le Data Lake (l'idée "bronze / silver / gold")
C'est juste une organisation de dossiers dans MinIO :
- **Bronze** (`lake/bronze/...`) : données **brutes** (copie fidèle de ce qui arrive).
- **Silver** (`lake/silver/...`) : données **nettoyées/enrichies** (format Parquet, colonnes utiles).
- **Gold** (`lake/gold/...`) : **indicateurs métier** prêts à lire (KPI agrégés, table Delta).

### Spark : les mots importants
- **Driver** : le programme principal qui pilote le travail (dans ce projet : le conteneur Jupyter qui lance le script).
- **Cluster Manager** : le chef qui distribue le travail (Spark Master en mode standalone).
- **Workers** : les machines qui fournissent des ressources (2 workers ici).
- **Executors** : les processus sur les workers qui exécutent les tâches et gardent des données en cache.
- **SparkSession / SparkContext** : l'objet Python par lequel on parle à Spark.
- **RDD** : ancienne API Spark bas niveau (liste distribuée d'objets). Puissante mais moins optimisée.
- **DataFrame** : table distribuée avec colonnes/Schéma. Plus facile et optimisée par Spark (Catalyst).
- **Transformation** : opération "paresseuse" (lazy) — Spark note quoi faire, mais ne calcule pas tout de suite (`filter`, `map`, `select`...).
- **Action** : déclenche le calcul réel (`count`, `collect`, `show`, `write`...).
- **DAG / Shuffle** : Spark construit un plan (DAG). Un `shuffle` = échange de données entre machines (coûteux), par ex. lors d'un `groupBy`/`reduceByKey`.

---

## 3) Les données du projet

### 3.1 Les événements de commandes (flux Kafka / fichier historique)
Chaque commande est un JSON avec exactement ces champs :

```json
{
  "order_id": "ORD-0000123",
  "restaurant_id": "R-045",
  "customer_id": "C-08812",
  "city": "Casablanca",
  "status": "DELIVERED",
  "amount_mad": 145.50,
  "items_count": 3,
  "distance_km": 4.2,
  "courier_id": "L-CAS-07",
  "event_time": "2026-11-15T12:34:56Z"
}
```

- `status` : `CREATED`, `PICKED_UP`, `DELIVERED`, `CANCELLED`
- `event_time` : date/heure ISO-8601 (UTC, finit par `Z`)

### 3.2 Le référentiel restaurants
Fichier `producer/restaurants.json` : **200 restaurants** (50 par ville), avec `restaurant_id, name, city, category, latitude, longitude`.

### 3.3 Le générateur `producer/producer.py`
Il simule des cas réels (important pour le projet) :
- **~5 % d'événements en retard** (jusqu'à 15 minutes)
- **~2 % de doublons** (même `order_id` ET même `status`)

Deux modes :
- `--mode file` : génère un fichier historique `data/orders_history.jsonl` (batch).
- `--mode kafka` : envoie les événements en continu dans Kafka (streaming).

---

## 4) Ce qu'il faut produire (attendus)

### Scripts / code
Un script par partie dans `src/` (c'est déjà la structure du dépôt) :
- `part1_cluster_check.py` … `part6_production_pipeline.py` + `common/`.

### Captures obligatoires (à mettre dans `docs/screenshots/`)
- Spark Master UI montrant **2 Workers actifs**.
- **DAG et stages** dans Spark UI (Parties 2 et 3).
- Sortie de **`explain(True)`** (Partie 3).
- **Sink console** avec plusieurs micro-batches (Partie 5).
- Résultat `mc ls --recursive local/lake/` montrant **bronze/silver/gold**.
- Top 10 **PageRank** et nombre de **composantes connexes** (Partie 4).
- Résultat de **`DESCRIBE HISTORY`** sur la table Delta Gold.
- Résultat de **`kafka-consumer-groups.sh --describe`** (Partie 6).

### Rapport
- PDF **10 pages max** répondant aux questions théoriques de chaque partie (le code/les logs donnent les preuves).

---

## 5) Structure du dépôt (où trouver quoi)

```text
.
├── docker-compose.yml          # lance toute la pile
├── .env                        # configuration (ports, identifiants, versions)
├── docker/                     # image Docker + init Kafka
├── producer/
│   ├── producer.py             # génère les commandes (file ou kafka)
│   └── restaurants.json        # référentiel 200 restaurants
├── src/
│   ├── common/                 # config, SparkSession, schémas, utilitaires
│   ├── part1_cluster_check.py  # Partie 1 : vérif cluster
│   ├── part2_rdd_batch.py      # Partie 2 : RDD batch
│   ├── part3_spark_sql.py      # Partie 3 : DataFrame/SQL
│   ├── part4_graphframes.py    # Partie 4 : graphes
│   ├── part5_structured_streaming.py  # Partie 5 : streaming Kafka
│   ├── part6_production_pipeline.py   # Partie 6 : pipeline prod (Delta)
│   ├── copy_to_lake.py         # copie l'historique dans MinIO (bronze)
│   └── smoke_test.py           # test de santé de la pile
├── data/                       # fichiers générés en local (ex: orders_history.jsonl)
└── docs/                       # synthèse, décisions, captures, rapport
```

---

## 6) Prérequis (à installer avant)

1. **Docker Desktop** (avec Docker Compose). Allouer au moins **8 Go de RAM** à Docker.
2. **Git**.
3. (Optionnel) **Python** sur ta machine pour lancer les tests du producteur hors Docker.

> Sur Windows, les commandes ci-dessous fonctionnent dans PowerShell. Lance Docker Desktop avant.

---

## 7) Lancer le projet pas à pas

### Étape A — Démarrer l'environnement
À la racine du projet :

```bash
docker compose build
docker compose up -d
```

Cela démarre : Kafka, Spark Master + 2 Workers, MinIO, Jupyter.  
Deux init automatiques se font : création du topic `orders` (3 partitions) et du bucket `lake`.

Vérifier que tout tourne :
```bash
docker compose ps
```

### Étape B — Ouvrir les interfaces (dans le navigateur)
| URL | Quoi regarder |
|---|---|
| http://localhost:8080 | Spark Master (tu dois voir **2 Workers ALIVE**) |
| http://localhost:4040 | L'application Spark en cours (DAG/stages) — visible seulement pendant un job |
| http://localhost:9001 | Console MinIO (login : `minioadmin` / `minioadmin123`) |
| http://localhost:8888 | JupyterLab (token : `fastfood-emsi`) |

### Étape C — Vérifications rapides (recommandé)
```bash
# Vérifie cluster + S3A + Delta + Kafka + GraphFrames
docker compose exec jupyter python3 /home/jovyan/src/smoke_test.py

# Vérifie le topic orders (doit afficher 3 partitions)
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders
```

### Étape D — Partie 1 (cluster)
```bash
docker compose exec jupyter python3 /home/jovyan/src/part1_cluster_check.py
```
À observer : version Spark, master, appName, `defaultParallelism`, 2 workers visibles sur :8080.

### Étape E — Générer les données (prérequis Parties 2-4)
```bash
# 1) Génère 50 000 commandes dans data/orders_history.jsonl
docker compose exec jupyter python3 /home/jovyan/producer/producer.py --mode file --n 50000

# 2) Copie l'historique dans MinIO : lake/bronze/history/
docker compose exec jupyter python3 /home/jovyan/src/copy_to_lake.py
```

### Étape F — Parties 2, 3, 4 (batch / graphes)
```bash
docker compose exec jupyter python3 /home/jovyan/src/part2_rdd_batch.py
docker compose exec jupyter python3 /home/jovyan/src/part3_spark_sql.py
docker compose exec jupyter python3 /home/jovyan/src/part4_graphframes.py
```

### Étape G — Parties 5 et 6 (streaming)
Il faut un producteur Kafka qui envoie des messages en continu.

**Terminal 1 (producteur)** :
```bash
docker compose --profile streaming up -d producer
```
(le producteur envoie ~20 événements/seconde dans le topic `orders`)

**Terminal 2 (Partie 5)** :
```bash
docker compose exec jupyter python3 /home/jovyan/src/part5_structured_streaming.py
```
Tu verras des micro-batches s'afficher en console. Arrêt : `Ctrl+C`.

**Partie 6** :
```bash
docker compose exec jupyter python3 /home/jovyan/src/part6_production_pipeline.py
```

**Preuve de reprise après arrêt (demandée Partie 6)** :
1. Laisse la Partie 6 tourner un peu, puis arrête-la (`Ctrl+C`).
2. Laisse le producteur tourner encore ~2 minutes.
3. Relance la Partie 6 : elle reprend grâce au **checkpoint** (pas de perte, pas de doublon).
4. Vérifie les offsets / consumer groups :
```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
```

### Étape H — Voir les fichiers dans MinIO (preuve bronze/silver/gold)
Dans la console MinIO (http://localhost:9001) ou avec le client `mc` (conteneur `minio-init`) :

```bash
docker compose run --rm --entrypoint /bin/sh minio-init -c "/opt/bitnami/minio-client/bin/mc alias set local http://minio:9000 minioadmin minioadmin123 >/dev/null && /opt/bitnami/minio-client/bin/mc ls --recursive local/lake/"
```

> Cette commande (ou son équivalent) donne le listing demandé au rapport : couches `bronze/`, `silver/`, `gold/`.

### Étape I — Arrêter / remettre à zéro
```bash
docker compose down        # arrête les conteneurs
docker compose down -v     # arrête + supprime les données (repart à zéro)
```

---

## 8) Comment chaque partie fonctionne (ce que fait le code)

### Partie 1 — Cluster
- Crée une `SparkSession` connectée au master `spark://spark-master:7077`.
- Affiche version, master, appName, nombre de cœurs (`defaultParallelism`).
- But : prouver que le cluster distribué fonctionne (2 workers).

### Partie 2 — Batch avec RDD (API bas niveau)
- Lit `orders_history.jsonl` en RDD (texte brut, parsé en JSON).
- Garde seulement les commandes `DELIVERED`.
- Calcule **CA total par ville** et **panier moyen par ville** avec `reduceByKey`.
- Donne le **top 5 restaurants**.
- Montre le **lineage** (`toDebugString`) et explique **transformations vs actions**, **shuffle**, **tolérance aux pannes**.

### Partie 3 — Spark SQL / DataFrames
- Relit les données avec un **schéma explicite** (`StructType`) (pas d'inférence).
- Calcule le CA par ville en **DataFrame** et en **SQL** (même résultat).
- Jointure commandes ↔ restaurants (broadcast de la petite table) -> **CA par catégorie et par ville**.
- Compare une **UDF Python** `distance_band` vs `when/otherwise` (natif, plus rapide).
- Écrit le résultat en **Parquet partitionné par `city`** (couche Silver).
- `explain(True)` montre le plan logique/optimisé/physique (Catalyst).

### Partie 4 — GraphFrames (graphes)
- Construit un graphe : sommets = clients + restaurants ; arêtes = client -> restaurant (nb commandes, montant).
- `inDegrees` / `outDegrees` : restaurants les plus fréquentés, clients les plus actifs.
- `pageRank` : restaurants "influents" (pas juste le volume brut).
- `connectedComponents` : groupes connectés.
- Motif (motif graph) : clients ayant commandé dans 2 restaurants de la même catégorie -> recommandation simple.
- `aggregateMessages` : CA par restaurant (vérifié par un `groupBy`).

### Partie 5 — Structured Streaming (temps réel)
- Lit le topic Kafka `orders` en flux (`readStream`).
- Parse le JSON avec le schéma explicite.
- Affiche le flux en **console** (append) — plusieurs micro-batches.
- Écrit le brut en **Bronze** (`lake/bronze/orders_raw/`) avec un **checkpoint** dédié.
- Calcule commandes par ville/statut (complete).
- Ajoute un **watermark 10 min** sur `event_time` : un événement qui arrive avec 15 min de retard est considéré comme trop tard pour les calculs fenêtrés/dédupliqués.

### Partie 6 — Pipeline "production"
- **Dédoublonnage** : `dropDuplicates(["order_id","status"])` + watermark.
- **Enrichissement** : jointure stream-static avec restaurants + `distance_band`.
- **Silver** : Parquet nettoyé (`lake/silver/orders_clean/`, partitionné ville/date).
- **Fenêtres** :
  - tumbling 10 min : nb commandes + CA par ville ;
  - sliding 10 min / glissement 5 min : taux d'annulation ;
  - session 5 min d'inactivité par `courier_id` : durée de session.
- **Gold** : KPI tumbling en **Delta Lake** (`lake/gold/kpi_city_10min/`), puis `DESCRIBE HISTORY`.
- **Reprise** : grâce au checkpoint, après arrêt/redémarrage on reprend au bon offset (pas de perte ni doublon).

---

## 9) Notions importantes à pouvoir expliquer à la soutenance

- **Pourquoi Spark plutôt que MapReduce ?** Spark garde les données en mémoire entre étapes (plus rapide) et offre un modèle flexible + un optimiseur (Catalyst) ; MapReduce écrit sur disque entre étapes et est rigide.
- **Transformation vs action** : transformation = lazy (construit le plan) ; action = déclenche l'exécution.
- **Shuffle** : redistribution des données par clé entre machines (coûteux, crée des stages).
- **RDD vs DataFrame** : RDD = bas niveau/non optimisé ; DataFrame = schéma + optimisations Catalyst/Tungsten.
- **Watermark** : seuil de retard toléré pour les données événementielles (ici 10 min).
- **Checkpoint** : sauvegarde de l'état/offsets du streaming pour reprendre après panne.
- **Exactly-once (idée)** : source rejouable (Kafka) + checkpoint + sink transactionnel/idempotent (Delta) = pas de perte ni doublon. La console ne garantit pas ça.

---

## 10) Problèmes fréquents (dépannage)

| Problème | Solution |
|---|---|
| `docker` non reconnu | Installer/lancer Docker Desktop |
| Port déjà utilisé (8080/8888/9000/9092...) | Fermer l'appli qui utilise le port ou modifier `docker-compose.yml` |
| Spark Master n'affiche pas 2 workers | `docker compose logs spark-worker-1` / `spark-worker-2`, attendre un peu |
| Erreur d'accès MinIO depuis Spark | L'endpoint doit être `http://minio:9000` (nom du service Docker, pas `localhost`) |
| Données bizarres / repartir propre | `docker compose down -v` puis relancer |
| La console streaming ne montre rien | Vérifier que le producteur tourne (`docker compose --profile streaming up -d producer`) et le topic `orders` |
| `localhost:4040` vide | Normal si aucun job Spark ne tourne ; relance un script |

---

## 11) Checklist avant de rendre

- [ ] `docker compose up -d` OK, 2 workers visibles sur :8080
- [ ] `smoke_test.py` OK
- [ ] Parties 1 à 6 exécutées sur le cluster
- [ ] Captures dans `docs/screenshots/` (les 8 demandées)
- [ ] Couches `bronze/`, `silver/`, `gold/` visibles dans MinIO
- [ ] `DESCRIBE HISTORY` Gold capturé
- [ ] Rapport PDF (<= 10 pages)
- [ ] README à jour + dépôt GitHub en ligne

> Astuce : garde ce manuel ouvert pendant la soutenance ; il suit exactement le plan du sujet.