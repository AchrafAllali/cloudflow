# CloudFlow – Plateforme de données

Pipeline de données sur les séismes (API publique USGS), exécuté en local avec Docker.

![Tableau de bord](docs/images/dashboard.png)

## Architecture

    API USGS -> Airflow -> Bronze (JSON) -> Silver (CSV) -> PostgreSQL
             -> contrôle qualité -> Gold (vues SQL, dbt) -> FastAPI + tableau de bord

## Technologies
Python, Apache Airflow, SeaweedFS (S3), PostgreSQL, dbt, FastAPI, Docker Compose, GitHub Actions

## Fonctionnalités
- Pipeline quotidien avec relance automatique des tâches
- Architecture Medallion (Bronze, Silver, Gold)
- Contrôle qualité dans le pipeline et tests de données avec dbt
- Intégration continue : syntaxe, configuration, image de l'API et tests dbt sur PostgreSQL

## Lancer le projet

    cp .env.example .env        # puis changer les mots de passe
    docker compose --profile storage --profile orchestration up -d
    docker compose exec seaweedfs sh -c "echo 's3.bucket.create -name bronze' | weed shell"
    docker compose exec seaweedfs sh -c "echo 's3.bucket.create -name silver' | weed shell"

Mot de passe Airflow (utilisateur `admin`) :

    docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated

1. Activer le DAG `seismes_pipeline` sur http://localhost:8080 et attendre qu'il réussisse.
2. Créer les modèles dbt : `docker compose --profile dbt run --rm --build dbt build`
3. Démarrer l'API : `docker compose --profile api up -d --build api`
4. Ouvrir http://localhost:8000

## Prochaines étapes
Spark, Kafka, Terraform, Ansible, Prometheus et Grafana.