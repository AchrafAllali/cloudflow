# Architecture CloudFlow

    Sources (API, CSV, événements)
        |-- batch ----> Airflow ---------.
        '-- streaming -> Kafka ----------+--> Spark
                                               |
                         Data Lake S3 (SeaweedFS) : Bronze -> Silver
                                               |
                         PostgreSQL + dbt : modèles Gold
                                               |
                         FastAPI + dashboard

    Transverse : Docker, Terraform, Ansible, GitHub Actions, Prometheus, Grafana

## Décisions
- SeaweedFS remplace MinIO, dont l'édition communautaire est archivée.
- Airflow en mode `standalone` pour économiser la RAM (développement seulement).
- Services démarrés par profils Docker Compose.

## Cloud (phase 6) : OCI Always Free
- 1 VM VM.Standard.A1.Flex (ARM) : 2 OCPU, 12 Go de RAM au total.
- 1 VCN, 1 sous-réseau public, SSH limité à votre adresse IP.
- Vérifier les limites et la disponibilité dans la console avant de créer.
