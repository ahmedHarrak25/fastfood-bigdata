"""Recherche le tag le plus récent des images MinIO utilisables publiquement.

Usage : python tools/find_minio_tags.py
"""

import json
import urllib.request

REPOS = ["bitnamilegacy/minio", "bitnamilegacy/minio-client"]


def list_tags(repo: str) -> list:
    token_url = (
        "https://auth.docker.io/token?service=registry.docker.io"
        f"&scope=repository:{repo}:pull"
    )
    with urllib.request.urlopen(token_url, timeout=30) as response:
        token = json.load(response)["token"]
    request = urllib.request.Request(
        f"https://registry-1.docker.io/v2/{repo}/tags/list",
        headers={"Authorization": f"Bearer {token}"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response).get("tags", [])


def main() -> None:
    # Serveur MinIO : dernière génération embarquant encore la console web
    # (MinIO l'a retirée du serveur open source en mars 2025).
    prefixes = ("2024.", "2025.0", "2025.1", "2025.2")
    for repo in REPOS:
        try:
            tags = list_tags(repo)
            filtered = sorted(t for t in tags if t.startswith(prefixes))
            print(f"{repo} : {len(tags)} tags au total")
            print(f"  25 tags de la periode visée : {filtered[-25:]}")
        except Exception as exc:
            print(f"{repo} : ERREUR {exc}")


if __name__ == "__main__":
    main()
