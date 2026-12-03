
import os

from dotenv import load_dotenv
from sqlalchemy import URL, create_engine, text

# Charger les paramètres du fichier .env situé à la racine.
load_dotenv()

required_variables = [
    "PGHOST",
    "PGPORT",
    "PGDATABASE",
    "PGUSER",
    "PGPASSWORD",
    "PGSCHEMA",
]

missing = [key for key in required_variables if not os.getenv(key)]

if missing:
    raise RuntimeError(
        f"Variables manquantes dans le fichier .env : {', '.join(missing)}"
    )

# Construire l'URL proprement pour gérer les caractères spéciaux
# éventuels dans le mot de passe.
connection_url = URL.create(
    drivername="postgresql+psycopg",
    username=os.environ["PGUSER"],
    password=os.environ["PGPASSWORD"],
    host=os.environ["PGHOST"],
    port=int(os.environ["PGPORT"]),
    database=os.environ["PGDATABASE"],
)

engine = create_engine(
    connection_url,
    pool_pre_ping=True,
    connect_args={"connect_timeout": 10},
)

try:
    with engine.connect() as connection:
        info = connection.execute(
            text("""
                SELECT
                    current_database() AS database_name,
                    current_user AS username,
                    version() AS postgres_version
            """)
        ).mappings().one()

        print("Connexion PostgreSQL réussie.")
        print(f"Base : {info['database_name']}")
        print(f"Utilisateur : {info['username']}")
        print(f"Version : {info['postgres_version'].split(',')[0]}")

        schema = os.environ["PGSCHEMA"]

        tables = connection.execute(
            text("""
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = :schema
                  AND table_type = 'BASE TABLE'
                ORDER BY table_name
            """),
            {"schema": schema},
        ).scalars().all()

        print(f"\nTables trouvées dans le schéma {schema} :")

        for table in tables:
            print(f"- {table}")

        print(f"\nNombre de tables détectées : {len(tables)}")

finally:
    engine.dispose()
