import json
import logging
from pyflink.common import Types, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment, RuntimeContext
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.datastream.formats.json import JsonRowDeserializationSchema, JsonRowSerializationSchema
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import MapStateDescriptor
from pymongo import MongoClient
import psycopg2

from utils.idempotency import validate_idempotency_key
from utils.embed_client import EmbeddingClient
from utils.dlq import create_dlq_envelope

# --- Op 4A: Postgres actor_id Lookup for USER (user_id → actor_id) ---
def resolve_actor_id_from_postgres(user_id):
    """
    MongoDB stores user_id (internal user PK).
    PostgreSQL actors table maps user_id → actor_id for USER type.
    This resolves the canonical actor_id before Mongo fetch.
    """
    try:
        conn = psycopg2.connect(
            "host=postgres dbname=actor_db user=admin password=password",
            connect_timeout=2
        )
        cur = conn.cursor()
        cur.execute(
            "SELECT uuid FROM actors WHERE user_id = %s AND type = 'USER' LIMIT 1",
            (user_id,)
        )
        row = cur.fetchone()
        cur.close()
        conn.close()
        if row:
            return str(row[0])   # actor_id (uuid)
        return None
    except Exception as e:
        logging.error(f"Postgres actor_id resolve failed for user_id={user_id}: {e}")
        return None

# --- Op 4A: MongoDB Fetch (USER Path) ---
def fetch_user_mongo(user_id):
    """
    MongoDB uses user_id (not actor_id) as its internal identifier.
    We query all 4 collections with user_id.
    """
    try:
        client = MongoClient("mongodb://admin:password@mongodb:27017", serverSelectionTimeoutMS=2000)
        db = client['user_db']

        # Inconsistent FK names handling (LLD Requirement)
        user = db.users.find_one({"_id": user_id}) or {}
        edu  = list(db.education.find({"userId": user_id}))
        exp  = list(db.experience.find({"user_id": user_id}))
        proj = list(db.projects.find({"userId": user_id}))

        # Op 5A: Unified Profile Text Construction
        parts = [f"{user.get('heading', '')}. {user.get('about', '')}. {user.get('location', '')}."]
        for e in edu:
            parts.append(f"Education: {e.get('degree')} in {e.get('field')}. {e.get('description', '')}.")
        for x in exp:
            parts.append(f"Experience: {x.get('position')} at {x.get('company')}. {x.get('description', '')}.")
        for p in proj:
            parts.append(f"Projects: {p.get('title')} - {p.get('description', '')}.")

        client.close()
        return " ".join(parts).strip()
    except Exception as e:
        logging.error(f"Mongo fetch failed for user_id={user_id}: {e}")
        return None

# --- Op 4B: Postgres Fetch (ENTITY Path) ---
def fetch_entity_postgres(actor_id):
    try:
        conn = psycopg2.connect(
            "host=postgres dbname=actor_db user=admin password=password",
            connect_timeout=2
        )
        cur = conn.cursor()
        cur.execute(
            "SELECT display_name, heading, about, location FROM actors "
            "WHERE uuid = %s AND type = 'ENTITY'",
            (actor_id,)
        )
        row = cur.fetchone()
        cur.close()
        conn.close()

        if not row:
            return ""
        # Op 5B: Entity Unified Profile Text
        return f"{row[0]}. {row[1]}. {row[2]}. Location: {row[3]}."
    except Exception as e:
        logging.error(f"Postgres fetch failed for actor_id={actor_id}: {e}")
        return None

# --- Op 3: Idempotency Check (Stateful RocksDB) ---
class IdempotencyCheck(KeyedProcessFunction):
    def open(self, runtime_context: RuntimeContext):
        state_desc = MapStateDescriptor("idempotency_state", Types.STRING(), Types.STRING())
        self.state = runtime_context.get_map_state(state_desc)

    def process_element(self, value, ctx: KeyedProcessFunction.Context):
        key = value['idempotency_key']
        if not self.state.contains(key):
            self.state.put(key, str(ctx.timestamp()))
            yield value

def run_actors_pipeline():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    # Kafka Source (raw.actors)
    # user_id is the MongoDB-side identifier published by source services
    type_info = Types.ROW_NAMED(
        ["actor_id", "actor_type", "user_id", "operation", "collection_name",
         "changed_fields", "is_deleted", "created_at", "updated_at",
         "idempotency_key", "schema_version"],
        [Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING(),
         Types.STRING(), Types.LIST(Types.STRING()), Types.BOOLEAN(),
         Types.LONG(), Types.LONG(), Types.STRING(), Types.STRING()]
    )

    deserializer = JsonRowDeserializationSchema.builder().type_info(type_info).build()
    kafka_source = FlinkKafkaConsumer(
        "raw.actors",
        deserializer,
        {"bootstrap.servers": "kafka:29092", "group.id": "flink-actors-embedding"}
    )

    # Kafka Sink (ingest.actors)
    out_type_info = Types.ROW_NAMED(
        ["actor_id", "actor_type", "profile_vector", "is_deleted",
         "updated_at", "operation", "schema_version"],
        [Types.STRING(), Types.STRING(), Types.LIST(Types.FLOAT()),
         Types.BOOLEAN(), Types.LONG(), Types.STRING(), Types.STRING()]
    )
    serializer = JsonRowSerializationSchema.builder().with_type_info(out_type_info).build()
    kafka_sink = FlinkKafkaProducer(
        "ingest.actors",
        serializer,
        {"bootstrap.servers": "kafka:29092"}
    )

    def process_actor(event):
        from pyflink.common import Row

        # Resolve actor_id for USER (Mongo stores user_id, not actor_id)
        if event['actor_type'] == 'USER':
            actor_id_out = resolve_actor_id_from_postgres(event['user_id'])
            if not actor_id_out:
                logging.warning(f"Could not resolve actor_id for user_id={event['user_id']}, dropping.")
                return None
        else:
            actor_id_out = event['actor_id']

        # is_deleted check: if true, do not call embedding worker
        if event['is_deleted']:
            return Row(
                actor_id=actor_id_out,
                actor_type=event['actor_type'],
                profile_vector=[],
                is_deleted=True,
                updated_at=event['updated_at'],
                operation="UPSERT" if event['operation'] == "UPDATE" else "INSERT",
                schema_version="1.0"
            )

        # 1. Branching & Fetch (for active actors)
        if event['actor_type'] == 'USER':
            embed_text = fetch_user_mongo(event['user_id'])
        else:
            embed_text = fetch_entity_postgres(actor_id_out)

        if not embed_text:
            logging.warning(f"Empty profile text for actor={actor_id_out}, dropping.")
            return None

        # 2. Embedding API Call
        client = EmbeddingClient()
        vector = client.get_fused_embedding(embed_text)

        if not vector or vector == "NON_TRANSIENT_ERROR":
            logging.error(f"Embedding failed for actor={actor_id_out}")
            return None

        # 3. Build Final Row
        return Row(
            actor_id=actor_id_out,
            actor_type=event['actor_type'],
            profile_vector=vector,
            is_deleted=False,
            updated_at=event['updated_at'],
            operation="UPSERT" if event['operation'] == "UPDATE" else "INSERT",
            schema_version="1.0"
        )

    # Execution Flow
    ds = env.add_source(kafka_source) \
        .filter(lambda x: validate_idempotency_key(x)) \
        .key_by(lambda x: x['actor_id']) \
        .process(IdempotencyCheck()) \
        .map(process_actor, output_type=out_type_info) \
        .filter(lambda x: x is not None)

    ds.add_sink(kafka_sink)
    env.execute("Actor Embedding Pipeline v3.0")

if __name__ == '__main__':
    run_actors_pipeline()