import logging
from datetime import datetime, timezone

from dotenv import load_dotenv
from google.cloud import bigquery
import os

# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
load_dotenv(os.path.join(PROJECT_ROOT, ".env"))

PROJECT_ID = os.getenv("GCP_PROJECT_ID")
BQ_DATASET = os.getenv("BQ_DATASET")

if not PROJECT_ID or not BQ_DATASET:
    raise ValueError("GCP_PROJECT_ID ou BQ_DATASET manquant dans .env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

client = bigquery.Client(project=PROJECT_ID)
RESULTS_TABLE = f"{PROJECT_ID}.{BQ_DATASET}.quality_check_results"

# Identifiant de cette exécution
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

# Schéma de la table des résultats (réutilisé pour la création
# et pour le job de chargement)
RESULTS_SCHEMA = [
    bigquery.SchemaField("run_id", "STRING"),
    bigquery.SchemaField("check_name", "STRING"),
    bigquery.SchemaField("table_name", "STRING"),
    bigquery.SchemaField("severity", "STRING"),
    bigquery.SchemaField("status", "STRING"),
    bigquery.SchemaField("failed_rows", "INT64"),
    bigquery.SchemaField("total_rows", "INT64"),
    bigquery.SchemaField("checked_at", "TIMESTAMP"),
]


# --------------------------------------------------
# 2. Définition des contrôles
# --------------------------------------------------

checks = [
    {
        "name": "customer_id_not_null",
        "table": "olist_customers",
        "severity": "HIGH",
        "sql": """
            SELECT COUNTIF(customer_id IS NULL) AS failed_rows,
                   COUNT(*) AS total_rows
            FROM `{p}.{d}.olist_customers`
        """,
    },
    {
        "name": "customer_id_unique",
        "table": "olist_customers",
        "severity": "HIGH",
        "sql": """
            SELECT COUNT(*) AS failed_rows,
                   (SELECT COUNT(*) FROM `{p}.{d}.olist_customers`)
                       AS total_rows
            FROM (
                SELECT customer_id
                FROM `{p}.{d}.olist_customers`
                GROUP BY customer_id
                HAVING COUNT(*) > 1
            )
        """,
    },
    {
        "name": "order_id_not_null",
        "table": "olist_orders",
        "severity": "HIGH",
        "sql": """
            SELECT COUNTIF(order_id IS NULL) AS failed_rows,
                   COUNT(*) AS total_rows
            FROM `{p}.{d}.olist_orders`
        """,
    },
    {
        "name": "order_id_unique",
        "table": "olist_orders",
        "severity": "HIGH",
        "sql": """
            SELECT COUNT(*) AS failed_rows,
                   (SELECT COUNT(*) FROM `{p}.{d}.olist_orders`)
                       AS total_rows
            FROM (
                SELECT order_id
                FROM `{p}.{d}.olist_orders`
                GROUP BY order_id
                HAVING COUNT(*) > 1
            )
        """,
    },
    {
        "name": "order_customer_reference",
        "table": "olist_orders",
        "severity": "HIGH",
        "sql": """
            SELECT COUNT(*) AS failed_rows,
                   (SELECT COUNT(*) FROM `{p}.{d}.olist_orders`)
                       AS total_rows
            FROM `{p}.{d}.olist_orders` o
            LEFT JOIN `{p}.{d}.olist_customers` c
                ON o.customer_id = c.customer_id
            WHERE o.customer_id IS NOT NULL
              AND c.customer_id IS NULL
        """,
    },
    {
        "name": "order_items_order_reference",
        "table": "olist_order_items",
        "severity": "HIGH",
        "sql": """
            SELECT COUNT(*) AS failed_rows,
                   (SELECT COUNT(*) FROM `{p}.{d}.olist_order_items`)
                       AS total_rows
            FROM `{p}.{d}.olist_order_items` i
            LEFT JOIN `{p}.{d}.olist_orders` o
                ON i.order_id = o.order_id
            WHERE i.order_id IS NOT NULL
              AND o.order_id IS NULL
        """,
    },
    {
        "name": "order_items_product_reference",
        "table": "olist_order_items",
        "severity": "HIGH",
        "sql": """
            SELECT COUNT(*) AS failed_rows,
                   (SELECT COUNT(*) FROM `{p}.{d}.olist_order_items`)
                       AS total_rows
            FROM `{p}.{d}.olist_order_items` i
            LEFT JOIN `{p}.{d}.olist_products` p
                ON i.product_id = p.product_id
            WHERE i.product_id IS NOT NULL
              AND p.product_id IS NULL
        """,
    },
    {
        "name": "order_items_seller_reference",
        "table": "olist_order_items",
        "severity": "HIGH",
        "sql": """
            SELECT COUNT(*) AS failed_rows,
                   (SELECT COUNT(*) FROM `{p}.{d}.olist_order_items`)
                       AS total_rows
            FROM `{p}.{d}.olist_order_items` i
            LEFT JOIN `{p}.{d}.olist_sellers` s
                ON i.seller_id = s.seller_id
            WHERE i.seller_id IS NOT NULL
              AND s.seller_id IS NULL
        """,
    },
    {
        "name": "payments_order_reference",
        "table": "olist_order_payments",
        "severity": "HIGH",
        "sql": """
            SELECT COUNT(*) AS failed_rows,
                   (SELECT COUNT(*) FROM `{p}.{d}.olist_order_payments`)
                       AS total_rows
            FROM `{p}.{d}.olist_order_payments` p
            LEFT JOIN `{p}.{d}.olist_orders` o
                ON p.order_id = o.order_id
            WHERE p.order_id IS NOT NULL
              AND o.order_id IS NULL
        """,
    },
    {
        "name": "review_score_valid",
        "table": "olist_order_reviews",
        "severity": "MEDIUM",
        "sql": """
            SELECT COUNTIF(
                review_score IS NULL OR review_score NOT BETWEEN 1 AND 5
            ) AS failed_rows,
            COUNT(*) AS total_rows
            FROM `{p}.{d}.olist_order_reviews`
        """,
    },
    {
        "name": "order_item_price_non_negative",
        "table": "olist_order_items",
        "severity": "MEDIUM",
        "sql": """
            SELECT COUNTIF(price < 0 OR price IS NULL) AS failed_rows,
                   COUNT(*) AS total_rows
            FROM `{p}.{d}.olist_order_items`
        """,
    },
    {
        "name": "payment_value_non_negative",
        "table": "olist_order_payments",
        "severity": "MEDIUM",
        "sql": """
            SELECT COUNTIF(payment_value < 0 OR payment_value IS NULL)
                       AS failed_rows,
                   COUNT(*) AS total_rows
            FROM `{p}.{d}.olist_order_payments`
        """,
    },
]


# --------------------------------------------------
# 3. Créer la table des résultats
# --------------------------------------------------

def create_results_table():
    table = bigquery.Table(RESULTS_TABLE, schema=RESULTS_SCHEMA)
    client.create_table(table, exists_ok=True)


# --------------------------------------------------
# 4. Exécuter les contrôles
# --------------------------------------------------

def run_checks():
    create_results_table()
    results = []

    for check in checks:
        try:
            sql = check["sql"].format(
                p=PROJECT_ID,
                d=BQ_DATASET,
            )

            row = next(iter(client.query(sql).result()))
            failed_rows = int(row["failed_rows"] or 0)
            total_rows = int(row["total_rows"] or 0)

            status = "PASS" if failed_rows == 0 else "FAIL"

            result = {
                "run_id": RUN_ID,
                "check_name": check["name"],
                "table_name": check["table"],
                "severity": check["severity"],
                "status": status,
                "failed_rows": failed_rows,
                "total_rows": total_rows,
                "checked_at": datetime.now(timezone.utc).isoformat(),
            }

            results.append(result)

            logging.info(
                "%s | %s | anomalies=%s/%s",
                status,
                check["name"],
                failed_rows,
                total_rows,
            )

        except Exception:
            logging.exception(
                "Erreur pendant le contrôle : %s",
                check["name"],
            )
            raise

    # Enregistrer les résultats via un job de chargement BigQuery
    # plutôt que par des insertions en streaming.

    job_config = bigquery.LoadJobConfig(
        schema=RESULTS_SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
    )

    job = client.load_table_from_json(
        results,
        RESULTS_TABLE,
        job_config=job_config,
    )

    job.result()  # Attendre la fin du chargement

    logging.info(
        "Résultats enregistrés dans BigQuery : %s",
        RESULTS_TABLE,
    )

    passed = sum(r["status"] == "PASS" for r in results)
    failed = sum(r["status"] == "FAIL" for r in results)

    print("\n========== DATA QUALITY REPORT ==========")
    print(f"Run ID : {RUN_ID}")
    print(f"Contrôles exécutés : {len(results)}")
    print(f"PASS : {passed}")
    print(f"FAIL : {failed}")
    print(f"Résultats : {RESULTS_TABLE}")
    print("=========================================")

    for result in results:
        print(
            f'{result["status"]:4} | '
            f'{result["check_name"]:38} | '
            f'{result["failed_rows"]}/{result["total_rows"]}'
        )


if __name__ == "__main__":
    run_checks()