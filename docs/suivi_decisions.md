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
| D6 | 2026-11-04 | MinIO + mc : images **quay.io** (les images Docker Hub de MinIO ont été retirées en 2025, 404 confirmé) ; tag `latest` à épingler par digest après le premier pull | Reproductibilité sans connaître à l'avance un tag RELEASE valide |
| D7 | 2026-11-04 | `producer.py` écrit par le binôme | Le PDF mentionne un « générateur fourni » non joint au dossier ; on respecte à la lettre la spécification (modes file/kafka, ~5 % retards ≤ 15 min, ~2 % doublons, schéma JSON exact) |
| D8 | 2026-11-04 | Checkpoints Structured Streaming sur `s3a://lake/checkpoints` | Conforme au schéma de bucket exigé par le PDF (section 2.2) |
| D9 | 2026-11-04 | Un script `.py` par partie + notebooks d'exploration | Le PDF accepte « notebooks ou scripts » ; scripts = versionnables, reproductibles, faciles à démontrer |
| D10 | 2026-11-04 | `spark.sql.shuffle.partitions=8` (au lieu de 200) | Cluster réduit (4 coeurs) ; 200 partitions créeraient des tâches vides et ralentiraient les agrégations |
| D11 | 2026-11-04 | Spark `standalone` lancé via `spark-class org.apache.spark.deploy.*` en premier plan | Les sbin/start-*.sh se détachent (le conteneur s'arrêterait) ; spark-class garde le processus au premier plan |
| D12 | 2026-11-04 | `commons-pool2` téléchargé seulement si absent de la distribution Spark | Éviter deux versions du même jar sur le classpath |
