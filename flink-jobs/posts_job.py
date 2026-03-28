import json
import logging
from pyflink.common import WatermarkStrategy, Types
from pyflink.datastream import StreamExecutionEnvironment, RuntimeContext
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer
from pyflink.datastream.formats.json import JsonRowDeserializationSchema
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import MapStateDescriptor
# Utils imports
from utils.idempotency import validate_idempotency_key
from utils.embed_client import EmbeddingClient
from utils.dlq import create_dlq_envelope

def run_post_pipeline():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1) # LLD Section 4.1 Requirement

    # Kafka Source Configuration (raw.posts)
    # image_urls removed — media presence now signalled by media_ids list from Cassandra
    type_info = Types.ROW_NAMED(
        ["post_id", "actor_id", "operation", "content", "tags", "media_ids",
         "post_type", "visibility", "is_deleted", "created_at", "updated_at",
         "idempotency_key", "schema_version"],
        [Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING(),
         Types.LIST(Types.STRING()), Types.LIST(Types.STRING()),
         Types.STRING(), Types.STRING(), Types.BOOLEAN(),
         Types.LONG(), Types.LONG(), Types.STRING(), Types.STRING()]
    )

    deserialization_schema = JsonRowDeserializationSchema.builder() \
        .type_info(type_info).build()

    kafka_consumer = FlinkKafkaConsumer(
        topics='raw.posts',
        deserialization_schema=deserialization_schema,
        properties={'bootstrap.servers': 'kafka:29092', 'group.id': 'flink-posts-embedding'}
    )

    ds = env.add_source(kafka_consumer)

    # OP 2: Validation — drop if no post_id or bad idempotency key
    ds = ds.filter(lambda x: x['post_id'] is not None and validate_idempotency_key(x))

    # OP 2B: post_type filter — only process 'Original' posts.
    # 'Repost' and 'Share' are forwarded as-is with null vectors and empty tags.
    def route_by_post_type(event):
        """Returns (event, is_original) tuple."""
        return event

    # Split into two streams based on post_type
    original_stream = ds.filter(lambda x: x['post_type'] == 'Original')
    non_original_stream = ds.filter(lambda x: x['post_type'] != 'Original')

    # OP 3: Idempotency Check (RocksDB State) — applied to Original posts only
    class IdempotencyCheck(KeyedProcessFunction):
        def open(self, runtime_context: RuntimeContext):
            state_desc = MapStateDescriptor("idempotency_state", Types.STRING(), Types.STRING())
            self.state = runtime_context.get_map_state(state_desc)

        def process_element(self, value, ctx: KeyedProcessFunction.Context):
            key = value['idempotency_key']
            if not self.state.contains(key):
                self.state.put(key, str(ctx.timestamp()))
                yield value

    # Kafka Sink Setup (ingest.posts)
    from pyflink.datastream.connectors.kafka import FlinkKafkaProducer
    from pyflink.datastream.formats.json import JsonRowSerializationSchema

    out_type_info = Types.ROW_NAMED(
        ["post_id", "actor_id", "content_vector", "tags", "is_deleted",
         "post_type", "visibility", "created_at", "updated_at", "operation", "schema_version"],
        [Types.STRING(), Types.STRING(), Types.LIST(Types.FLOAT()),
         Types.STRING(),   # tags serialized as JSON string: {"tag": [vector]}
         Types.BOOLEAN(), Types.STRING(), Types.STRING(),
         Types.LONG(), Types.LONG(), Types.STRING(), Types.STRING()]
    )

    serializer = JsonRowSerializationSchema.builder().with_type_info(out_type_info).build()
    kafka_sink = FlinkKafkaProducer(
        "ingest.posts",
        serializer,
        {"bootstrap.servers": "kafka:29092"}
    )

    # OP 4 & 5: Embedding + Tag Vocabulary — Original posts only
    def process_original_post(event):
        from pyflink.common import Row
        
        # is_deleted check: if true, do not call embedding worker
        if event['is_deleted']:
            return Row(
                post_id=event['post_id'],
                actor_id=event['actor_id'],
                content_vector=[],               # empty for deleted
                tags="{}",                       # empty for deleted
                is_deleted=True,
                post_type=event['post_type'],
                visibility=event['visibility'],
                created_at=event['created_at'],
                updated_at=event['updated_at'],
                operation="UPSERT" if event['operation'] == "UPDATE" else "INSERT",
                schema_version="1.0"
            )

        client = EmbeddingClient()

        # OP 4: Multimodal vs. Text-only decision based on media_ids presence in Cassandra
        # If media_ids list is non-empty, the post has associated images → multimodal embed
        has_media = bool(event['media_ids'] and len(event['media_ids']) > 0)

        if has_media:
            # Pass media_ids as image_urls — embedding worker resolves GCS URLs internally
            # (In production, pass actual GCS URLs resolved from Cassandra media_by_id)
            image_url_list = list(event['media_ids'])  # treated as opaque handles for simulation
            vector = client.get_fused_embedding(event['content'], image_url_list)
        else:
            # Text-only embed
            vector = client.get_fused_embedding(event['content'], None)

        if not vector or vector == "NON_TRANSIENT_ERROR":
            logging.error(f"Failed to embed post: {event['post_id']}")
            return None

        # OP 5: Tag Embedding — each unique tag gets its own 1024-dim vector
        # Output: JSON string {"tag_name": [1024-dim vector], ...}
        tag_dict = {}
        if event['tags']:
            for tag in event['tags']:
                tag_clean = tag.lower().strip().lstrip('#')
                if not tag_clean:
                    continue
                tag_vector = client.get_fused_embedding(tag_clean, None)
                if tag_vector and tag_vector != "NON_TRANSIENT_ERROR":
                    tag_dict[tag_clean] = tag_vector
                else:
                    logging.warning(f"Tag embed failed for '{tag_clean}', skipping tag.")

        tags_json = json.dumps(tag_dict)  # serialized as JSON string for Kafka Row

        # OP 6: Assemble Ingest Row
        return Row(
            post_id=event['post_id'],
            actor_id=event['actor_id'],
            content_vector=vector,
            tags=tags_json,                          # {"machinelearning": [0.12, ...], "ai": [...]}
            is_deleted=event['is_deleted'],           # passed through as-is (true or false)
            post_type=event['post_type'],
            visibility=event['visibility'],
            created_at=event['created_at'],
            updated_at=event['updated_at'],
            operation="UPSERT" if event['operation'] == "UPDATE" else "INSERT",
            schema_version="1.0"
        )

    # OP 6 (Non-Original): Repost / Share — null embedding, empty tags, pass through
    def process_non_original_post(event):
        from pyflink.common import Row
        return Row(
            post_id=event['post_id'],
            actor_id=event['actor_id'],
            content_vector=[],               # null embedding
            tags="{}",                       # empty tag dict
            is_deleted=event['is_deleted'],
            post_type=event['post_type'],
            visibility=event['visibility'],
            created_at=event['created_at'],
            updated_at=event['updated_at'],
            operation="UPSERT" if event['operation'] == "UPDATE" else "INSERT",
            schema_version="1.0"
        )

    # Build & merge both streams into the single Kafka sink
    original_processed = original_stream \
        .key_by(lambda x: x['post_id']) \
        .process(IdempotencyCheck()) \
        .map(process_original_post, output_type=out_type_info) \
        .filter(lambda x: x is not None)

    non_original_processed = non_original_stream \
        .map(process_non_original_post, output_type=out_type_info)

    original_processed.union(non_original_processed).add_sink(kafka_sink)

    env.execute("Post Embedding Pipeline v3.0")

if __name__ == '__main__':
    run_post_pipeline()