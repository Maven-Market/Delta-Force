# Maven Market — End-to-End Data Pipeline

## Architecture

Medallion lakehouse pattern: **Bronze → Silver → Gold → DQ → Notify**

### Pipeline Layers

| Layer | Source | Engine | Tables |
|-------|--------|--------|--------|
| **Bronze** | CSV (AutoLoader), MongoDB, Kafka | Spark Python Tasks | 9 tables |
| **Silver** | Bronze tables | Spark Declarative Pipeline (DLT) | 11 tables (SCD2 + cleansed) |
| **Gold** | Silver tables | Spark Declarative Pipeline (DLT) | 9 tables (dims, facts, aggs) |
| **DQ** | Gold tables | Spark Declarative Pipeline (DLT) | 4 validation tables |
| **Notify** | — | Spark Declarative Pipeline (DLT) | 1 audit log |

### Job DAG (8 tasks)

```
ingest_csv ──────┐
ingest_mongo ────┤
ingest_kafka_inv ┼──→ silver_transformations ──→ gold_star_schema ──┬──→ data_quality_checks
ingest_kafka_ord ┘                                                  └──→ pipeline_notification
```

## Project Structure

```
maven-market/
├── databricks.yml              # DABs config (dev + prod targets)
├── .flake8                     # Linting config
├── requirements.txt            # CI dependencies
├── resources/
│   ├── maven_market_jobs.yml   # Job definition (8 tasks)
│   └── maven_market_pipelines.yml  # 4 pipeline definitions
├── config/
│   ├── dev/                    # Dev environment config
│   └── prod/                   # Prod environment config
├── src/
│   ├── bronze/                 # 4 ingestion scripts
│   ├── silver/                 # DLT Silver transformations
│   ├── gold/                   # DLT Gold star schema
│   ├── quality/                # DLT data quality validation
│   ├── utils/                  # Logger, config loader, notifications
│   └── Governance/             # Row/column security setup
├── tests/                      # pytest test suite
│   ├── test_unit.py            # Offline unit tests
│   ├── test_config.py          # Config validation tests
│   ├── test_integration_*.py   # Integration tests (run on Databricks)
│   └── test_reconciliation.py  # End-to-end reconciliation
├── policies/
│   └── cluster_policy.json
└── .github/workflows/
    └── deploy.yml              # CI/CD: lint → test → validate → deploy → run
```

## CI/CD Pipeline (GitHub Actions)

### Stages

1. **Lint & Test** — `flake8` linting + `pytest` unit tests (runs on every push/PR)
2. **Validate Bundle** — `databricks bundle validate` for dev + prod (PR only)
3. **Deploy & Run** — `databricks bundle deploy` + `databricks bundle run` (push to main/dev)

### Branch Strategy

| Branch | Target | Action |
|--------|--------|--------|
| `dev` | dev | Deploy to dev workspace |
| `main` | prod | Deploy to prod workspace |
| PR → `main` | — | Validate only (no deploy) |

### Required GitHub Secrets

- `DATABRICKS_HOST` — Workspace URL (e.g., `https://adb-xxx.azuredatabricks.net`)
- `DATABRICKS_TOKEN` — Personal access token or service principal token

## Deployment

### Local Development

```bash
# Validate the bundle
databricks bundle validate -t dev

# Deploy to dev
databricks bundle deploy -t dev

# Run the pipeline
databricks bundle run maven_market_pipeline_job -t dev
```

### Production (via CI/CD)

Merge to `main` → GitHub Actions automatically deploys to prod and triggers the pipeline.

### Manual Trigger

Use the GitHub Actions "workflow_dispatch" to manually trigger with target selection.

## Configuration

Environment-specific configs live in `config/dev/` and `config/prod/`:
- `dev_config.yaml` / `prod_config.yaml` — Paths, checkpoints, Kafka, secrets
- `config.json` — MongoDB connection details

Variables in `databricks.yml` dynamically set catalog/schema per target.
