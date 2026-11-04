"""Vérifie quels tags de bitnamilegacy/minio-client sont réellement pullables
(existence du manifest multi-arch) — la liste des tags peut inclure des
manifests purgés.

Usage : python tools/check_mc_tags.py
"""

import json
import urllib.request

REPO = "bitnamilegacy/minio-client"
CANDIDATS = [
    "2025.2.21-debian-12-r3",
    "2025.2.21-debian-12-r2",
    "2025.2.21-debian-12-r1",
    "2025.2.21-debian-12-r0",
    "2025.2.21",
    "2025.2.15-debian-12-r2",
    "2025.2.8-debian-12-r2",
    "2024.9.16-debian-12-r1",
    "latest",
]


def token_for(repo: str) -> str:
    url = (
        "https://auth.docker.io/token?service=registry.docker.io"
        f"&scope=repository:{repo}:pull"
    )
    with urllib.request.urlopen(url, timeout=30) as response:
        return json.load(response)["token"]


def main() -> None:
    token = token_for(REPO)
    for tag in CANDIDATS:
        request = urllib.request.Request(
            f"https://registry-1.docker.io/v2/{REPO}/manifests/{tag}",
            method="HEAD",
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": (
                    "application/vnd.docker.distribution.manifest.v2+json,"
                    "application/vnd.oci.image.index.v1+json,"
                    "application/vnd.docker.distribution.manifest.list.v2+json"
                ),
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=20) as response:
                print(f"  {tag} -> HTTP {response.status} PULLABLE")
        except urllib.error.HTTPError as error:
            print(f"  {tag} -> HTTP {error.code}")


if __name__ == "__main__":
    main()
