
import json
import logging
import os
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from google.cloud import bigquery
from sqlalchemy import URL, create_engine, inspect, text

# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

LOG_DIR = ROOT / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(
            LOG_DIR / "ingestion_to_bigquery.log",
            encoding="utf-8",
        ),
    ],
)
logger = logging.getLogger("datasentinel")

REQUIRED = [
    "PGHOST",
    "PGPORT",
    "PGDATABASE",
    "PGUSER",
    "PGPASSWORD",
    "PGSCHEMA",
    "GCP_PROJECT_ID",
    "BQ_DATASET",
    "BQ_LOCATION",
]

missing = [key for key in REQUIRED if not os.getenv(key)]
if missing:
    raise RuntimeError(
        f"Variables manquantes dans .env : {', '.join(missing)}"
    )

PROJECT_ID = os.environ["GCP_PROJECT_ID"]
DATASET_ID = os.environ["BQ_DATASET"]
LOCATION = os.environ["BQ_LOCATION"]
SOURCE_SCHEMA = os.environ["PGSCHEMA"]
BATCH_SIZE = 5000

run_id = uuid.uuid4().hex[:10]

# --------------------------------------------------
# 2. Connexions
# --------------------------------------------------

source_engine = create_engine(
    URL.create(
        "postgresql+psycopg",
        username=os.environ["PGUSER"],
        password=os.environ["PGPASSWORD"],
        host=os.environ["PGHOST"],
        port=int(os.environ["PGPORT"]),
        database=os.environ["PGDATABASE"],
    ),
    pool_pre_ping=True,
    connect_args={"connect_timeout": 10},
)

bq_client = bigquery.Client(project=PROJECT_ID)
dataset_ref = f"{PROJECT_ID}.{DATASET_ID}"

# --------------------------------------------------
# 3. Fonctions utilitaires
# --------------------------------------------------

def quote_table(connection, schema, table):
    preparer = connection.dialect.identifier_preparer
    return (
        f"{preparer.quote_schema(schema)}."
        f"{preparer.quote(table)}"
    )


def count_bigquery_rows(table_ref):
    query = f"SELECT COUNT(*) AS n FROM `{table_ref}`"
    job = bq_client.query(query, location=LOCATION)
    return next(iter(job.result()))["n"]


def load_one_table(connection, table_name):
    """Charge une table via staging, puis publie sa version complète."""

    source_table = quote_table(
        connection, SOURCE_SCHEMA, table_name
    )

    source_count = connection.execute(
        text(f"SELECT COUNT(*) FROM {source_table}")
    ).scalar_one()

    target_ref = f"{dataset_ref}.{table_name}"
    staging_name = f"_stg_{table_name}_{run_id}"
    staging_ref = f"{dataset_ref}.{staging_name}"

    logger.info(
        "Début : %s | lignes source : %s",
        table_name,
        source_count,
    )

    staging_created = False
    rows_loaded = 0

    try:
        # Lecture par lots : évite de charger toute la table en RAM.
        query = f"SELECT * FROM {source_table}"

        with connection.execution_options(
            stream_results=True
        ).execute(text(query)) as result:
            columns = list(result.keys())

            while True:
                records = result.fetchmany(BATCH_SIZE)
                if not records:
                    break

                frame = pd.DataFrame(
                    records,
                    columns=columns,
                )

                # Le premier lot crée la table temporaire.
                # Les lots suivants ajoutent des lignes.
                job_config = bigquery.LoadJobConfig(
                    write_disposition=(
                        "WRITE_TRUNCATE"
                        if not staging_created
                        else "WRITE_APPEND"
                    ),
                )

                job = bq_client.load_table_from_dataframe(
                    frame,
                    staging_ref,
                    job_config=job_config,
                    location=LOCATION,
                )
                job.result()

                staging_created = True
                rows_loaded += len(frame)

                logger.info(
                    "%s : %s / %s lignes lues",
                    table_name,
                    rows_loaded,
                    source_count,
                )

                del frame

        # Gérer également une table source vide.
        if not staging_created:
            pg_columns = inspect(connection).get_columns(
                table_name,
                schema=SOURCE_SCHEMA,
            )

            pg_to_bq = {
                "SMALLINT": "INTEGER",
                "INTEGER": "INTEGER",
                "BIGINT": "INTEGER",
                "REAL": "FLOAT",
                "DOUBLE PRECISION": "FLOAT",
                "BOOLEAN": "BOOLEAN",
                "DATE": "DATE",
                "TIMESTAMP WITHOUT TIME ZONE": "DATETIME",
                "TIMESTAMP WITH TIME ZONE": "TIMESTAMP",
                "NUMERIC": "NUMERIC",
            }

            schema = []
            for column in pg_columns:
                pg_type = str(column["type"]).upper()
                bq_type = next(
                    (
                        value
                        for pg_name, value in pg_to_bq.items()
                        if pg_type.startswith(pg_name)
                    ),
                    "STRING",
                )
                schema.append(
                    bigquery.SchemaField(
                        column["name"],
                        bq_type,
                        mode=(
                            "NULLABLE"
                            if column["nullable"]
                            else "REQUIRED"
                        ),
                    )
                )

            bq_client.create_table(
                bigquery.Table(staging_ref, schema=schema)
            )
            staging_created = True

        # Contrôle avant de publier la table.
        staged_count = count_bigquery_rows(staging_ref)

        if staged_count != source_count:
            raise RuntimeError(
                f"Écart source/staging : "
                f"{source_count} != {staged_count}"
            )

        # Publication : remplacer la table cible uniquement après
        # chargement et validation du staging.
        copy_config = bigquery.CopyJobConfig(
            write_disposition="WRITE_TRUNCATE"
        )

        copy_job = bq_client.copy_table(
            staging_ref,
            target_ref,
            job_config=copy_config,
            location=LOCATION,
        )
        copy_job.result()

        destination_count = count_bigquery_rows(target_ref)

        if destination_count != source_count:
            raise RuntimeError(
                f"Écart source/destination : "
                f"{source_count} != {destination_count}"
            )

        # Supprimer le staging après validation complète.
        bq_client.delete_table(staging_ref, not_found_ok=True)

        logger.info(
            "SUCCÈS : %s | source=%s | destination=%s",
            table_name,
            source_count,
            destination_count,
        )

        return {
            "table": table_name,
            "status": "SUCCESS",
            "source_rows": source_count,
            "staging_rows": staged_count,
            "destination_rows": destination_count,
        }

    except Exception:
        logger.exception("Échec du chargement de %s", table_name)
        # On conserve le staging en cas d'échec pour faciliter
        # le diagnostic et éviter de perdre les données préparées.
        raise


# --------------------------------------------------
# 4. Orchestration du chargement
# --------------------------------------------------

def main():
    report = {
        "pipeline": "datasentinel_postgres_bigquery",
        "run_id": run_id,
        "started_at": datetime.now(timezone.utc).isoformat(),
        "source_database": os.environ["PGDATABASE"],
        "source_schema": SOURCE_SCHEMA,
        "destination_dataset": dataset_ref,
        "batch_size": BATCH_SIZE,
        "tables": [],
        "errors": [],
        "status": "SUCCESS",
    }

    try:
        dataset = bq_client.get_dataset(dataset_ref)

        if dataset.location.upper() != LOCATION.upper():
            raise RuntimeError(
                f"Région du dataset : {dataset.location}; "
                f"région configurée : {LOCATION}"
            )

        with source_engine.connect() as connection:
            table_names = inspect(connection).get_table_names(
                schema=SOURCE_SCHEMA
            )

            if not table_names:
                raise RuntimeError(
                    f"Aucune table trouvée dans {SOURCE_SCHEMA}"
                )

            logger.info(
                "%s tables à traiter", len(table_names)
            )

            for table_name in sorted(table_names):
                # Défense supplémentaire : les noms de tables
                # doivent rester des identifiants simples.
                if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", table_name):
                    report["errors"].append({
                        "table": table_name,
                        "error": "Nom de table non pris en charge",
                    })
                    report["status"] = "PARTIAL_FAILURE"
                    continue

                try:
                    table_result = load_one_table(
                        connection, table_name
                    )
                    report["tables"].append(table_result)

                except Exception as exc:
                    report["errors"].append({
                        "table": table_name,
                        "error": str(exc),
                    })
                    report["status"] = "PARTIAL_FAILURE"

    except Exception as exc:
        logger.exception("Échec global du pipeline")
        report["errors"].append({"error": str(exc)})
        report["status"] = "FAILED"

    finally:
        source_engine.dispose()
        bq_client.close()

    report["finished_at"] = datetime.now(timezone.utc).isoformat()

    report_path = LOG_DIR / f"ingestion_report_{run_id}.json"
    report_path.write_text(
        json.dumps(report, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    logger.info("Statut final : %s", report["status"])
    logger.info("Rapport : %s", report_path)

    if report["status"] != "SUCCESS":
        raise RuntimeError(
            "Ingestion incomplète. Consulte le rapport JSON et les logs."
        )


if __name__ == "__main__":
    main()
