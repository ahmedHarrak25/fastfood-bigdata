# Suivi des décisions techniques

> Trace des choix techniques pris pendant le projet, avec leur justification.
> Chaque version citée a été **vérifiée en ligne** (HTTP 200) via
> [tools/verify_versions.py](../tools/verify_versions.py) avant d'être adoptée.

| # | Date | Décision | Justification |
|---|------|----------|---------------|
| D1 | 2026-11-04 | Spark **3.5.9** (image `apache/spark:3.5.9-python3`) | Branche 3.5 imposée par le PDF ; la 3.5.4 n'existe pas en image Docker `-python3` (404) ; 3.5.9 = dernière maintenance de la branche 3.5, connecteur Kafka 3.5.9 publié sur Maven Central |
| D2 | 2026-11-04 | JARs pré-téléchargés **dans les images Docker** (aucun `--packages` au lancement) | Reproductibilité sur une autre machine + démarrage instantané des jobs ; crucial le jour de la soutenance |
| D3 | 2026-11-04 | Connecteur Kafka : `spark-sql-kafka-0-10_2.12:3.5.9` + `spark-token-provider-kafka-0-10_2.12:3.5.9` + `kafka-clients:3.4.1` | Versions déclarées dans le POM parent de Spark 3.5.9 (`kafka.version=3.4.1`), vérifiées |
| D4 | 2026-11-04 | Delta Lake **3.2.0** (`delta-spark_2.12` + `delta-storage`) | Branche Delta compatible Spark 3.5.x ; artefacts Maven Central vérifiés |
| D5 | 2026-11-04 | GraphFrames : jar `graphframes:graphframes:0.8.3-spark3.5-s_2.12` téléchargé depuis **repos.spark-packages.org** (Maven Central ne l'héberge pas, 404) ; module **Python vendored** depuis le tag GitHub `v0.8.3` | Coordinate **imposée par le PDF** ; PyPI n'héberge que la version 0.6 (2018) |
| D6 | 2026-11-04 | MinIO + mc : images **`bitnamilegacy/minio:2025.7.23-debian-12-r5`** et **`bitnamilegacy/minio-client:2025.7.21-debian-12-r3`** (Docker Hub, pull anonyme, tags figés) | Le MinIO officiel exige depuis 2025 un compte sur quay.io **et** Docker Hub (401 sur les deux registres, 410 sur dl.min.io) ; les images Bitnami archivées contiennent le logiciel MinIO officiel et restent publiquement accessibles ; la console + création de bucket via `MINIO_DEFAULT_BUCKETS` vérifiées au démarrage |
| D7 | 2026-11-04 | `producer.py` écrit par le binôme | Le PDF mentionne un « générateur fourni » non joint au dossier ; on respecte à la lettre la spécification (modes file/kafka, ~5 % retards ≤ 15 min, ~2 % doublons, schéma JSON exact) |
| D8 | 2026-11-04 | Checkpoints Structured Streaming sur `s3a://lake/checkpoints` | Conforme au schéma de bucket exigé par le PDF (section 2.2) |
| D9 | 2026-11-04 | Un script `.py` par partie + notebooks d'exploration | Le PDF accepte « notebooks ou scripts » ; scripts = versionnables, reproductibles, faciles à démontrer |
| D10 | 2026-11-04 | `spark.sql.shuffle.partitions=8` (au lieu de 200) | Cluster réduit (4 coeurs) ; 200 partitions créeraient des tâches vides et ralentiraient les agrégations |
| D11 | 2026-11-04 | Spark `standalone` lancé via `spark-class org.apache.spark.deploy.*` en premier plan | Les sbin/start-*.sh se détachent (le conteneur s'arrêterait) ; spark-class garde le processus au premier plan |
| D12 | 2026-11-04 | `commons-pool2` téléchargé seulement si absent de la distribution Spark | Éviter deux versions du même jar sur le classpath |
| D13 | 2026-11-04 | JARs additionnels au **Driver** : `PYSPARK_SUBMIT_ARGS` (`--jars ...`) défini en ENV de l'image Jupyter. Les **Executors** standalone les reçoivent déjà via leur classpath système (`-cp /opt/spark/jars/*`) — aucun `spark.jars` ni broadcast de jars nécessaire | En PySpark, SparkSubmit ne peuple le classloader applicatif du Driver qu'avec les jars passés **sur la ligne de commande** ; ni le classpath système JVM ni la conf `spark.jars` ne le font (diagnostiqué par introspection du `MutableURLClassLoader` : 0 URLs). Le `spark.jars` avait en plus pour effet de bord d'envoyer 280 Mo de jars aux Executors à chaque application (erreurs de transport) |
| D14 | 2026-11-04 | Catalogue Delta = **`org.apache.spark.sql.delta.catalog.DeltaCatalog`** (et non `io.delta.sql.DeltaCatalog`) | La classe `io.delta.sql.DeltaCatalog` n'existe plus dans les jars Delta 2.x/3.x (vérifié par inspection du jar) : elle est citée par d'anciens tutoriels et provoque une `ClassNotFoundException` |
| D15 | 2026-11-04 | `numpy==1.26.4` ajouté au venv Jupyter | `pyspark.ml` (importé par `graphframes.lib.pregel`) requiert numpy |
| D16 | 2026-11-04 | Provider S3A explicite `org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider` | Sans lui, la chaîne par défaut de hadoop-aws 3.3.4 se termine sur les credentials EC2 (inexistants en local) et échoue ; nom de classe vérifié dans le jar |
| D17 | 2026-11-04 | Attente active des Executors (`wait_for_executors` dans `common/spark.py`) | En standalone, l'allocation des Executors est **asynchrone** : un contrôle immédiat après `getOrCreate()` voit 0 Executor |
