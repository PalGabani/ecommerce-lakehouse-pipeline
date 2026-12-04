# E-commerce Order and Inventory Lakehouse

A course project for **Data Stores and Pipelines** that builds a small batch lakehouse for e-commerce orders and inventory. It uses PySpark for ingestion, data quality, and analytics, and Apache Hudi for mutable Silver tables and historical snapshots.

## What this project demonstrates

- A Bronze → Silver → Gold data pipeline using Parquet and Apache Hudi Copy-on-Write tables.
- Schema and business-rule validation, deduplication, and quarantine records with failure reasons.
- Hudi inserts and upserts that handle duplicate and late-arriving order events using event sequence and timestamps.
- Hudi time travel to compare historical and current order states.
- Spark-generated CSV reports for order, payment, product, and inventory analysis.

```text
Raw CSV
  └── Bronze (raw Parquet)
        ├── Quarantine (invalid records and reasons)
        └── Silver (validated Hudi tables)
              ├── Time-travel comparison
              └── Gold (business reports in CSV)
```

## Repository layout

```text
.
├── configs/       Pipeline paths and analytics settings
├── raw/           Four small input CSV files
├── scripts/       Spark submit wrappers and pipeline runner
├── src/           PySpark ingestion, quality, lakehouse, and analytics code
├── screenshots/   Local execution evidence (not tracked by Git)
├── processed/     Generated tables, reports, quarantine data, and logs (not tracked)
├── Dockerfile
├── requirements.txt
└── README.md
```

`processed/` is created when the pipeline runs. It contains generated Spark and Hudi output, so it is excluded from Git. The screenshots also show local terminal details and a student identifier; they are excluded until you review and redact them. If you want to publish evidence, add sanitized screenshots deliberately.

## Run the pipeline

### Docker (recommended)

From the project directory, with Docker Desktop configured for Linux containers:

```powershell
docker build -t ecommerce-lakehouse .
docker run --rm -it --mount "type=bind,source=$($PWD.Path),target=/project" ecommerce-lakehouse bash scripts/run_all.sh
```

The first run in either environment downloads Spark/Hudi dependencies and needs network access. Allow Docker around 6 GB of memory. To run the late-event validation after the pipeline:

```powershell
docker run --rm -it --mount "type=bind,source=$($PWD.Path),target=/project" ecommerce-lakehouse bash scripts/validation_spark_submit.sh
```

### Linux or WSL

Use Python 3.11, Java 17, and Bash. From the project directory:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
bash scripts/run_all.sh
bash scripts/validation_spark_submit.sh
```

The pipeline uses Spark `local[2]` with 3 GB driver memory. `scripts/run_all.sh` runs ingestion, Hudi processing/time travel, and analytics; the separate validation script checks late-arriving events. A full rerun rebuilds the demonstration outputs from the original CSV inputs.

## Outputs

The run writes results under `processed/`:

- `bronze/`: raw input records as Parquet.
- `quarantine/`: rejected records and data-quality failure reasons.
- `silver/`: Hudi order, inventory, and movement tables, including commit metadata.
- `gold/`: CSV business reports.
- `logs/`: stage logs from the full pipeline runner.

The Gold reports include order counts by status, gross paid order value, top products, low-stock products, paid but unshipped orders, inventory movement summaries, cancelled-but-paid orders, and historical order changes. The low-stock threshold and top-N limit are configured in `configs/ecommerce_prod.yml`.

## Recorded assignment run

The following results are from the project’s recorded execution on **3 December 2026**; they are provided as a reference, not as a guarantee for every environment.

| Check | Result |
| --- | ---: |
| Input records ingested to Bronze | 1,690 |
| Data-quality rejects | 25 |
| Within-batch duplicate records removed | 44 |
| Additional movements quarantined for unknown products | 5 |
| Inventory movements applied | 295 |
| Final Hudi order records | 1,055 |
| Orders identified with historical changes | 113 |
| Gold reports generated | 8 |
| Gross value of orders marked PAID | 1,183,552.69 |

The paid-order amount is a gross analytical total, not audited net revenue. Cancelled orders marked as paid are reported separately for reconciliation.

## Technology

- Python 3.11, PySpark / Apache Spark 3.5.3
- Apache Hudi 0.15.0, Scala 2.12
- Java 17, PyYAML 6.0.2
- Docker support via the included `Dockerfile`

## Before making this repository public

- Confirm that the course permits redistribution of the supplied CSV inputs.
- Review screenshots before publishing; the originals are ignored because they contain local terminal details and a student identifier.
- No license is included. Add a license only if you intend to grant others permission to reuse the work.

References: [Apache Spark 3.5.3](https://spark.apache.org/docs/3.5.3/) · [Apache Hudi 0.15.0](https://hudi.apache.org/docs/0.15.0/quick-start-guide/)
