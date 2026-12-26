# CloudFlow – Plateforme de données

Pipeline de données sur les séismes (API publique USGS), exécuté en local avec Docker.

![Tableau de bord](docs/images/dashboard.png)

## Architecture

    API USGS -> Airflow -> Bronze (JSON) -> Silver (CSV) -> PostgreSQL
             -> contrôle qualité -> Gold (vue SQL) -> FastAPI + tableau de bord

## Technologies
Python, Apache Airflow, SeaweedFS (S3), PostgreSQL, FastAPI, Docker Compose, GitHub Actions

## Fonctionnalités
- Pipeline quotidien avec relance automatique des tâches
- Architecture Medallion (Bronze, Silver, Gold)
- Contrôle qualité des données
- Intégration continue (syntaxe, configuration, image Docker)

## Lancer le projet

    cp .env.example .env        # puis changer les mots de passe
    docker compose --profile storage --profile orchestration --profile api up -d --build
    docker compose exec seaweedfs sh -c "echo 's3.bucket.create -name bronze' | weed shell"
    docker compose exec seaweedfs sh -c "echo 's3.bucket.create -name silver' | weed shell"

Mot de passe Airflow (utilisateur `admin`) :

    docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated

Activer le DAG `seismes_pipeline` sur http://localhost:8080, puis ouvrir http://localhost:8000.

## Prochaines étapes
Spark, Kafka, dbt, Terraform, Ansible, Prometheus et Grafana.