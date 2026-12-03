
import os

from dotenv import load_dotenv
from google.cloud import bigquery

load_dotenv()

project_id = os.getenv("GCP_PROJECT_ID")
dataset_id = os.getenv("BQ_DATASET")
location = os.getenv("BQ_LOCATION", "EU")

if not project_id or not dataset_id:
    raise RuntimeError(
        "GCP_PROJECT_ID ou BQ_DATASET manquant dans .env"
    )

client = bigquery.Client(project=project_id)

dataset_ref = f"{project_id}.{dataset_id}"

try:
    dataset = client.get_dataset(dataset_ref)
    print("Connexion BigQuery réussie !")
    print(f"Projet : {project_id}")
    print(f"Dataset : {dataset.dataset_id}")
    print(f"Région : {dataset.location}")

    if dataset.location != location:
        raise RuntimeError(
            f"Région attendue : {location}, "
            f"région réelle : {dataset.location}"
        )

except Exception as exc:
    print(f"Erreur BigQuery : {exc}")
    raise

finally:
    client.close()
