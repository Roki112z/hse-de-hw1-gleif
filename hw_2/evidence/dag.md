# Graph DAG Airflow

`docker compose exec -T scheduler airflow dags show gleif_company_links`

```mermaid
flowchart LR
    apply_history --> verify_result
    build_staging --> check_quality
    check_quality --> apply_history
    ingest_raw --> build_staging
```
