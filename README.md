# CloudFlow – Enterprise Data & Cloud Platform

## Installation (Windows 10/11)

1. PowerShell en administrateur : `wsl --install`, puis redémarrer.
2. Installer Docker Desktop (backend WSL 2), Git et VS Code.
3. Créer `C:\Users\<vous>\.wslconfig` :

        [wsl2]
        memory=5GB
        processors=3
        swap=4GB

   Puis `wsl --shutdown` et relancer Docker Desktop.

## Démarrage (dans le dossier du projet)

    cp .env.example .env        # puis modifier les mots de passe
    docker compose --profile orchestration --profile storage up -d
    docker compose --profile orchestration --profile storage ps

Créer les buckets :

    docker compose exec seaweedfs sh -c "echo 's3.bucket.create -name bronze' | weed shell"
    docker compose exec seaweedfs sh -c "echo 's3.bucket.create -name silver' | weed shell"

## Vérification
- Airflow : http://localhost:8080 (utilisateur `admin`). Mot de passe :

        docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated

- Activer puis lancer le DAG `healthcheck` : les deux tâches doivent être vertes.

## Arrêt

    docker compose --profile orchestration --profile storage down

`down -v` supprime aussi toutes les données.

## Git

    git init
    git add .
    git commit -m "Phase 1 : environnement Docker"
