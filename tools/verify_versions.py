"""Vérifie l'existence réelle des artefacts (Maven Central, Spark Packages,
PyPI, Docker Hub, quay.io) utilisés par le projet FastFood.ma.

Rôle : garantir la compatibilité des versions AVANT tout build Docker.
Usage : python tools/verify_versions.py
"""

import json
import ssl
import urllib.error
import urllib.request

MAVEN = "https://repo1.maven.org/maven2"
SPARK_PACKAGES = "https://repos.spark-packages.org"

# --- Artefacts Maven / Spark Packages attendus ---------------------------
MAVEN_ARTIFACTS = [
    "org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.9/spark-sql-kafka-0-10_2.12-3.5.9.jar",
    "org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.9/spark-token-provider-kafka-0-10_2.12-3.5.9.jar",
    "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar",
    "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar",
    "org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar",
    "com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar",
    "io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar",
    "io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar",
]
SPARK_PACKAGES_ARTIFACTS = [
    "graphframes/graphframes/0.8.3-spark3.5-s_2.12/graphframes-0.8.3-spark3.5-s_2.12.jar",
]

# --- Modules Python (PyPI) -----------------------------------------------
PYPI_PACKAGES = {
    "pyspark": "3.5.9",
    "delta-spark": "3.2.0",
    "jupyterlab": "4.2.5",
}

# --- Images Docker ---------------------------------------------------------
DOCKER_HUB_TAGS = [
    ("apache/spark", "3.5.9-python3"),
    ("apache/kafka", "3.7.1"),
]


def http_head(url: str):
    """Retourne le code HTTP d'une requête HEAD, ou la description de l'erreur."""
    try:
        request = urllib.request.Request(url, method="HEAD")
        with urllib.request.urlopen(request, timeout=20) as response:
            return response.status
    except urllib.error.HTTPError as error:
        return error.code
    except Exception as error:  # réseau indisponible, DNS, etc.
        return f"ERR {error}"


def quay_tags(repo: str) -> list:
    """Liste les tags d'un dépôt quay.io (récupération d'un token anonyme)."""
    token_url = f"https://quay.io/v2/auth?service=quay&scope=repository:{repo}:pull"
    with urllib.request.urlopen(token_url, timeout=20) as response:
        token = json.load(response).get("token")
    request = urllib.request.Request(
        f"https://quay.io/v2/{repo}/tags/list",
        headers={"Authorization": f"Bearer {token}"},
    )
    with urllib.request.urlopen(request, timeout=20) as response:
        return json.load(response).get("tags") or []


def main() -> None:
    print("=== Artefacts Maven Central ===")
    for artifact in MAVEN_ARTIFACTS:
        print(f"  {http_head(f'{MAVEN}/{artifact}'):>4}  {artifact}")

    print("=== Spark Packages ===")
    for artifact in SPARK_PACKAGES_ARTIFACTS:
        print(f"  {http_head(f'{SPARK_PACKAGES}/{artifact}'):>4}  {artifact}")

    print("=== PyPI ===")
    for package, version in PYPI_PACKAGES.items():
        print(f"  {http_head(f'https://pypi.org/pypi/{package}/{version}/json'):>4}  {package}=={version}")

    print("=== Docker Hub ===")
    for repo, tag in DOCKER_HUB_TAGS:
        print(f"  {http_head(f'https://hub.docker.com/v2/repositories/{repo}/tags/{tag}'):>4}  {repo}:{tag}")

    print("=== quay.io (MinIO) ===")
    try:
        tags = quay_tags("minio/minio")
        releases = sorted(t for t in tags if t.startswith("RELEASE"))
        print(f"  minio/minio : {len(tags)} tags, plus récents : {releases[-5:]}")
        print(f"  minio/mc    : {quay_tags('minio/mc')[:5]}")
    except Exception as error:
        print(f"  quay.io : ERR {error}")


if __name__ == "__main__":
    main()
