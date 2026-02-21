# Data Platform Workshop

Prototype data platform for an intelligent recommendation system.

## Quick Start

```powershell
cd data-platform-workshop
docker compose up -d
# wait ~30 seconds
.\scripts\create_topics.ps1
pip install -r requirements.txt
# Terminal 1:
python click_generator.py
# Terminal 2:
faust -A stream_processor.aggregator worker -l info
```

Airflow UI: http://localhost:8080 (admin / admin)
Kafka UI: http://localhost:8090

## Project Structure

```
data-platform-workshop/
в”њв”Ђв”Ђ docker-compose.yml
в”њв”Ђв”Ђ click_generator.py
в”њв”Ђв”Ђ requirements.txt
в”њв”Ђв”Ђ airflow_requirements.txt
в”њв”Ђв”Ђ stream_processor/
в”‚   в””в”Ђв”Ђ aggregator.py
в”њв”Ђв”Ђ flink_job/
в”‚   в””в”Ђв”Ђ window_aggregation.py
в”њв”Ђв”Ђ airflow/dags/
в”‚   в””в”Ђв”Ђ recommendation_dag.py
в”њв”Ђв”Ђ dbt/
в”‚   в”њв”Ђв”Ђ dbt_project.yml
в”‚   в”њв”Ђв”Ђ profiles.yml
в”‚   в””в”Ђв”Ђ models/
в”‚       в”њв”Ђв”Ђ schema.yml
в”‚       в”њв”Ђв”Ђ popular_products.sql
в”‚       в”њв”Ђв”Ђ orders_facts.sql
в”‚       в””в”Ђв”Ђ top_products.sql
в”њв”Ђв”Ђ terraform/
в”‚   в”њв”Ђв”Ђ main.tf
в”‚   в”њв”Ђв”Ђ variables.tf
в”‚   в””в”Ђв”Ђ terraform.tfvars.example
в”њв”Ђв”Ђ domains/clickstream/
в”‚   в””в”Ђв”Ђ README.md
в”њв”Ђв”Ђ scripts/
в”‚   в”њв”Ђв”Ђ create_topics.ps1
в”‚   в”њв”Ђв”Ђ check_redis.ps1
в”‚   в””в”Ђв”Ђ seed_orders.py
в””в”Ђв”Ђ .github/workflows/
    в””в”Ђв”Ђ ci.yml
```
