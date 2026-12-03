
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import URL, create_engine, inspect, text

# Racine du projet : C:\Dev\DataSentinel
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

LOG_DIR = PROJECT_ROOT / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "ingestion.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("datasentinel.ingestion")

REQUIRED_VARIABLES = [
    "PGHOST",
    "PGPORT",
    "PGDATABASE",
    "PGUSER",
    "PGPASSWORD",
    "PGSCHEMA",
]

missing = [key for key in REQUIRED_VARIABLES if not os.getenv(key)]
if missing:
    raise RuntimeError(
        f"Variables manquantes dans .env : {', '.join(missing)}"
    )

SCHEMA = os.environ["PGSCHEMA"]

engine = create_engine(
    URL.create(
        drivername="postgresql+psycopg",
        username=os.environ["PGUSER"],
        password=os.environ["PGPASSWORD"],
        host=os.environ["PGHOST"],
        port=int(os.environ["PGPORT"]),
        database=os.environ["PGDATABASE"],
    ),
    pool_pre_ping=True,
    connect_args={"connect_timeout": 10},
)


def run_ingestion():
    """Inventorie les tables sources et contrôle leur volume."""
    report = {
        "pipeline": "datasentinel_ingestion",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "database": os.environ["PGDATABASE"],
        "schema": SCHEMA,
        "status": "SUCCESS",
        "tables": [],
        "errors": [],
    }

    try:
        with engine.connect() as connection:
            inspector = inspect(connection)
            table_names = inspector.get_table_names(schema=SCHEMA)

            if not table_names:
                raise RuntimeError(
                    f"Aucune table trouvée dans le schéma {SCHEMA}"
                )

            logger.info(
                "%s table(s) détectée(s) dans %s",
                len(table_names),
                SCHEMA,
            )

            for table_name in sorted(table_names):
                try:
                    # Les noms sont échappés par le dialecte PostgreSQL.
                    quoted_table = (
                        f"{connection.dialect.identifier_preparer.quote_schema(SCHEMA)}."
                        f"{connection.dialect.identifier_preparer.quote(table_name)}"
                    )

                    count = connection.execute(
                        text(f"SELECT COUNT(*) FROM {quoted_table}")
                    ).scalar_one()

                    columns = inspector.get_columns(
                        table_name,
                        schema=SCHEMA,
                    )

                    table_info = {
                        "table": table_name,
                        "row_count": count,
                        "column_count": len(columns),
                        "columns": [
                            {
                                "name": column["name"],
                                "type": str(column["type"]),
                                "nullable": column["nullable"],
                            }
                            for column in columns
                        ],
                        "status": "SUCCESS",
                    }
                    report["tables"].append(table_info)

                    logger.info(
                        "%s : %s lignes, %s colonnes",
                        table_name,
                        count,
                        len(columns),
                    )

                except Exception as exc:
                    logger.exception("Échec sur la table %s", table_name)
                    report["errors"].append({
                        "table": table_name,
                        "error": str(exc),
                    })
                    report["status"] = "PARTIAL_FAILURE"

    except Exception as exc:
        logger.exception("Échec du pipeline")
        report["errors"].append({"error": str(exc)})
        report["status"] = "FAILED"

    finally:
        engine.dispose()

    report["finished_at"] = datetime.now(timezone.utc).isoformat()

    report_path = LOG_DIR / "last_ingestion_report.json"
    report_path.write_text(
        json.dumps(report, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    logger.info("Statut final : %s", report["status"])
    logger.info("Rapport enregistré : %s", report_path)

    if report["status"] != "SUCCESS":
        raise RuntimeError(
            f"Pipeline terminé avec le statut {report['status']}. "
            f"Consulte {report_path}"
        )

    return report


if __name__ == "__main__":
    run_ingestion()
