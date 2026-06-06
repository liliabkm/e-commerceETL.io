from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta
from io import BytesIO

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from kafka.consumer import KafkaConsumer
from kafka.errors import KafkaError

from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

# ─── Configuration du DAG ─────────────────────────────────────────────────────

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,  # Passer à True en prod
    "email_on_retry": False,
}

# ─── Constantes & Variables d'environnement ────────────────────────────────────

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = "ecommerce.orders"
KAFKA_GROUP_ID = "airflow-orders-consumer-v2"

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
RAW_BUCKET = os.getenv("RAW_BUCKET", "ecommerce-raw")

# Sécurité pour éviter que le worker Airflow ne tourne indéfiniment
CONSUMER_TIMEOUT_MS = 30_000
MAX_MESSAGES_PER_RUN = 5_000


# ─── Schéma de données (PyArrow) ───────────────────────────────────────────────

ORDERS_SCHEMA = pa.schema([
    pa.field("event_id",         pa.string()),
    pa.field("order_id",         pa.string()),
    pa.field("customer_id",      pa.string()),
    pa.field("event_type",       pa.string()),
    pa.field("event_timestamp",  pa.timestamp("us", tz="UTC")),
    pa.field("status",           pa.string()),
    pa.field("subtotal",         pa.float64()),
    pa.field("discount_amount",  pa.float64()),
    pa.field("shipping_amount",  pa.float64()),
    pa.field("tax_amount",       pa.float64()),
    pa.field("total_amount",     pa.float64()),
    pa.field("currency",         pa.string()),
    pa.field("channel",          pa.string()),
    pa.field("payment_method",   pa.string()),
    pa.field("country",          pa.string()),
    pa.field("city",             pa.string()),
    pa.field("schema_version",   pa.string()),
    pa.field("producer_id",      pa.string()),
    pa.field("items_json",       pa.string()), # Stringifié ici, Spark s'occupera du flattening
    pa.field("_ingested_at",     pa.timestamp("us", tz="UTC")), # Métadonnées de tracing
    pa.field("_dag_run_id",      pa.string()),
])


# ─── Logique des Tâches ────────────────────────────────────────────────────────

def consume_orders_from_kafka(**context) -> dict:
    """ Récupère les messages de Kafka par lots """
    dag_run_id = context["run_id"]
    execution_date: datetime = context["data_interval_start"]

    log.info(f"Consuming from topic '{KAFKA_TOPIC}' | run_id={dag_run_id}")

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False, # On commit à la main dans la tâche suivante après l'écriture S3
        consumer_timeout_ms=CONSUMER_TIMEOUT_MS,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    messages = []
    partition_offsets: dict[int, int] = {}

    try:
        for message in consumer:
            messages.append(message.value)
            partition_offsets[message.partition] = message.offset

            if len(messages) >= MAX_MESSAGES_PER_RUN:
                log.info(f"Batch maximum atteint ({MAX_MESSAGES_PER_RUN}), arrêt de la collecte.")
                break

    except Exception as e:
        log.error(f"Erreur lors de la lecture Kafka : {e}")
        raise
    finally:
        consumer.close()

    log.info(f"Nombre de messages récupérés : {len(messages)}")

    return {
        "messages": messages,
        "count": len(messages),
        "partition_offsets": partition_offsets,
        "dag_run_id": dag_run_id,
        "execution_date": execution_date.isoformat(),
    }


def write_to_minio(**context) -> str:
    """ Convertit le lot de messages en Parquet et l'envoie sur MinIO """
    ti = context["task_instance"]
    result = ti.xcom_pull(task_ids="consume_from_kafka")

    messages = result["messages"]
    dag_run_id = result["dag_run_id"]
    execution_date_str = result["execution_date"]

    if not messages:
        log.info("Aucun nouveau message à traiter.")
        return "no_data"

    execution_date = datetime.fromisoformat(execution_date_str)
    ingested_at = datetime.utcnow()

    # Injection des métadonnées Airflow dans le payload
    for msg in messages:
        msg["items_json"] = json.dumps(msg.pop("items", []))
        msg["_ingested_at"] = ingested_at.isoformat()
        msg["_dag_run_id"] = dag_run_id

    # Création du DataFrame et conversion PyArrow Table
    df = pd.DataFrame(messages)
    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"], utc=True)
    df["_ingested_at"] = pd.to_datetime(df["_ingested_at"], utc=True)

    table = pa.Table.from_pandas(df, schema=ORDERS_SCHEMA, preserve_index=False)

    buffer = BytesIO()
    pq.write_table(table, buffer, compression="snappy", write_statistics=True)
    buffer.seek(0)

    # Partitionnement au format Hive (year/month/day)
    s3_key = (
        f"orders/"
        f"year={execution_date.year}/"
        f"month={execution_date.month:02d}/"
        f"day={execution_date.day:02d}/"
        f"orders_{execution_date.strftime('%Y%m%d_%H%M%S')}.parquet"
    )

    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

    s3.upload_fileobj(buffer, RAW_BUCKET, s3_key)

    full_path = f"s3://{RAW_BUCKET}/{s3_key}"
    log.info(f"Fichier sauvegardé avec succès → {full_path}")
    log.info(f"Taille du fichier : {buffer.getbuffer().nbytes / 1024:.1f} KB")

    return full_path


# ─── Déclaration du DAG ────────────────────────────────────────────────────────

with DAG(
    dag_id="kafka_orders_consumer",
    description="Ingestion Kafka vers MinIO (Raw Data Lake)",
    schedule_interval="*/15 * * * *", # Exécution toutes les 15 minutes
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["ingestion", "kafka", "orders"],
) as dag:

    consume = PythonOperator(
        task_id="consume_from_kafka",
        python_callable=consume_orders_from_kafka,
    )

    write = PythonOperator(
        task_id="write_parquet_to_minio",
        python_callable=write_to_minio,
    )

    consume >> write