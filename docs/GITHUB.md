# Mise en ligne du projet sur GitHub

Aucun dépôt distant n'est configuré (`git remote -v` est vide) et le CLI `gh`
n'est pas installé sur la machine. Voici la procédure à suivre **une fois le
dépôt créé sur github.com** pour obtenir le lien à rendre.

## 1. Créer le dépôt sur github.com

1. Aller sur <https://github.com/new> (compte GitHub connecté).
2. **Repository name** : `fastfood-bigdata` (ou le nom imposé par le module).
3. Laisser **Public** ou **Private** selon la consigne de l'enseignant.
4. **Ne pas** cocher « Add a README file », « .gitignore » ni « license » :
   le dépôt local contient déjà ces fichiers.
5. Cliquer sur **Create repository**.

## 2. Relier le dossier local au dépôt

Dans PowerShell, depuis le dossier du projet :

```powershell
cd "C:\Users\scame\OneDrive\Desktop\S9\BigData\Projet"
git remote add origin https://github.com/<TON-PSEUDO>/fastfood-bigdata.git
git branch -M main
git add .
git commit -m "Jalon 1 : parties 1-4 (cluster, RDD, Spark SQL, GraphFrames)"
git push -u origin main
```

Remplacer `<TON-PSEUDO>` par ton identifiant GitHub.

> Si la commande `git remote add` répond « remote origin already exists »,
> utiliser `git remote set-url origin https://github.com/<TON-PSEUDO>/fastfood-bigdata.git`.

## 3. Authentification

GitHub n'accepte plus le mot de passe du compte pour `git push` en HTTPS.
Si une fenêtre de connexion s'ouvre :

1. GitHub → **Settings** → **Developer settings** → **Personal access tokens** → **Tokens (classic)** ;
2. **Generate new token** → cocher `repo` → copier le token ;
3. Coller le token comme **mot de passe** (le nom d'utilisateur reste ton pseudo GitHub).

Alternative : installer Git Credential Manager (fourni avec Git for Windows)
et se connecter via le navigateur au premier `push`.

## 4. Vérification et lien à rendre

```powershell
git remote -v
git log --oneline -3
```

Le lien à mettre dans le rendu est :

```text
https://github.com/<TON-PSEUDO>/fastfood-bigdata
```

Il doit permettre de voir `docker-compose.yml`, `README.md`, les scripts
`src/part1_*.py`, `src/part2_*.py`, `src/part3_*.py`, `src/part4_*.py`,
`producer/producer.py` et `producer/restaurants.json`.

> Les données générées (`data/orders_history.jsonl`) sont volontairement
> exclues par `.gitignore` : elles se régénèrent avec
> `python producer/producer.py --mode file --n 50000`.
