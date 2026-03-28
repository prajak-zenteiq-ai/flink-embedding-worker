"""
send_kafka_triggers.py — Sends ALL records from Postgres/Cassandra to Kafka topics.
Configurable batch size and record limits.
"""
import json
import uuid
import time
import sys
import psycopg2
from cassandra.cluster import Cluster
from kafka import KafkaProducer

# Allow importing utils from project root
sys.path.insert(0, '.')
from utils.idempotency import generate_idempotency_key

# --- Config ---
# --- Config ---
ACTOR_LIMIT = 10   # 1500 se decrease karke 10 kar diya
POST_LIMIT = 20    # 2000 se decrease karke 20 kar diya
BATCH_LOG_INTERVAL = 5  # Progress har 5 records par dikhaye (kyunki total kam hai) # Print progress every N records

# --- Connections ---
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    batch_size=16384,      # 16KB batching for throughput
    linger_ms=10,          # Wait up to 10ms to batch
    buffer_memory=67108864 # 64MB buffer
)


def trigger_actor_events(limit=ACTOR_LIMIT):
    """Read actors from Postgres and send to raw.actors Kafka topic"""
    print(f"\n{'='*60}")
    print(f"📤 ACTORS PIPELINE: Sending up to {limit} actors to Kafka...")
    print(f"{'='*60}")
    
    conn = psycopg2.connect("host=localhost dbname=actor_db user=admin password=password")
    cur = conn.cursor()
    cur.execute(f"SELECT uuid, type, user_id, updated_at FROM actors LIMIT {limit}")
    rows = cur.fetchall()

    sent = 0
    for row in rows:
        ts = int(time.time() * 1000)
        a_id = str(row[0])
        upd_ts = int(row[3].timestamp() * 1000) if row[3] else ts
        
        event = {
            "actor_id": a_id,
            "actor_type": row[1],
            "user_id": str(row[2]) if row[2] else None,
            "operation": "INSERT",
            "collection_name": "users" if row[1] == 'USER' else None,
            "changed_fields": [],
            "is_deleted": False,
            "created_at": upd_ts - 10000,
            "updated_at": upd_ts,
            "idempotency_key": generate_idempotency_key(a_id, str(ts)),
            "schema_version": "1.0"
        }
        producer.send('raw.actors', value=event)
        sent += 1
        
        if sent % BATCH_LOG_INTERVAL == 0:
            print(f"  ✉️  Sent {sent}/{len(rows)} actors...")
    
    cur.close()
    conn.close()
    print(f"  ✅ Sent {sent} Actor triggers to Kafka topic 'raw.actors'")
    return sent


def trigger_post_events(limit=POST_LIMIT):
    """Read posts from Cassandra, resolve media URLs, and send to raw.posts Kafka topic"""
    print(f"\n{'='*60}")
    print(f"📤 POSTS PIPELINE: Sending up to {limit} posts to Kafka...")
    print(f"{'='*60}")
    
    cluster = Cluster(['127.0.0.1'])
    session = cluster.connect('post_ks')
    
    # Cassandra LIMIT
    query = f"SELECT post_id, actor_id, content, tags, media_ids, post_type, visibility, created_at FROM post_by_id LIMIT {limit}"
    rows = list(session.execute(query))
    
    sent = 0
    multimodal = 0
    text_only = 0
    
    for row in rows:
        ts = int(time.time() * 1000)
        p_id = str(row.post_id)
        
        # Send media_ids as raw UUID list — Flink decides multimodal vs text-only
        # based on presence (non-empty) of media_ids. GCS URL resolution is Flink's job.
        media_id_list = [str(m) for m in row.media_ids] if row.media_ids else []

        if media_id_list:
            multimodal += 1
        else:
            text_only += 1

        event = {
            "post_id": p_id,
            "actor_id": str(row.actor_id),
            "operation": "INSERT",
            "content": row.content,
            "tags": list(row.tags) if row.tags else [],
            "media_ids": media_id_list,       # raw UUIDs, not resolved GCS URLs
            "post_type": row.post_type,
            "visibility": row.visibility,
            "is_deleted": False,
            "created_at": int(row.created_at.timestamp() * 1000) if row.created_at else ts - 10000,
            "updated_at": ts,
            "idempotency_key": generate_idempotency_key(p_id, str(ts)),
            "schema_version": "1.0"
        }
        producer.send('raw.posts', value=event)
        sent += 1
        
        if sent % BATCH_LOG_INTERVAL == 0:
            print(f"  ✉️  Sent {sent}/{len(rows)} posts (📸 {multimodal} multimodal, 📝 {text_only} text-only)...")
    
    cluster.shutdown()
    print(f"  ✅ Sent {sent} Post triggers to Kafka topic 'raw.posts'")
    print(f"     📸 Multimodal: {multimodal} | 📝 Text-only: {text_only}")
    return sent


if __name__ == "__main__":
    start = time.time()
    
    print("🚀 Starting Kafka Trigger Pipeline")
    print(f"   Timestamp: {time.strftime('%Y-%m-%d %H:%M:%S')}")
    
    try:
        actors_sent = trigger_actor_events()
        posts_sent = trigger_post_events()
        
        print(f"\n⏳ Flushing Kafka producer...")
        producer.flush()
        
        elapsed = time.time() - start
        
        print(f"\n{'='*60}")
        print(f"🎉 ALL TRIGGERS SENT SUCCESSFULLY!")
        print(f"{'='*60}")
        print(f"   📊 Total actors: {actors_sent}")
        print(f"   📊 Total posts:  {posts_sent}")
        print(f"   ⏱️  Time elapsed: {elapsed:.1f}s")
        print(f"   📈 Throughput:    {(actors_sent + posts_sent) / elapsed:.0f} events/sec")
        print(f"{'='*60}")
        
    except Exception as e:
        print(f"\n❌ Error during simulation: {e}")
        import traceback
        traceback.print_exc()