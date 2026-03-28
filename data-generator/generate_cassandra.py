from cassandra.cluster import Cluster
import uuid
import random
from datetime import datetime, timedelta

# Connection setup
cluster = Cluster(['127.0.0.1'])
session = cluster.connect()

# Keyspace setup
session.execute("CREATE KEYSPACE IF NOT EXISTS post_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
session.set_keyspace('post_ks')

# 1. Media Table
session.execute("""
    CREATE TABLE IF NOT EXISTS media_by_id (
        media_id uuid PRIMARY KEY,
        gcs_url text,
        media_type text
    )
""")

# 2. Post Table
session.execute("""
    CREATE TABLE IF NOT EXISTS post_by_id (
        post_id uuid PRIMARY KEY,
        actor_id uuid,
        content text,
        post_type text,
        visibility text,
        is_deleted boolean,
        media_ids list<uuid>,
        tags list<text>,
        created_at timestamp,
        updated_at timestamp
    )
""")

# --- Realistic Content Pools ---
REAL_IMAGES = [
    "https://images.unsplash.com/photo-1517694712202-14dd9538aa97",  # coding laptop
    "https://images.unsplash.com/photo-1505740420928-5e560c06d30e",  # headphones
    "https://images.unsplash.com/photo-1523275335684-37898b6baf30",  # watch
    "https://images.unsplash.com/photo-1498050108023-c5249f4df085",  # code screen
    "https://images.unsplash.com/photo-1461749280684-dccba630e2f6",  # programming
    "https://images.unsplash.com/photo-1504639725590-34d0984388bd",  # data
    "https://images.unsplash.com/photo-1555949963-ff9fe0c870eb",     # server rack
    "https://images.unsplash.com/photo-1551288049-bebda4e38f71",     # dashboard
]

POST_CONTENTS = [
    "Just deployed a real-time embedding pipeline with Apache Flink! Processing 100K events/sec with PyFlink. The DataStream API is incredibly powerful for multimodal AI workloads. #Flink #AI",
    "Exploring the intersection of Kafka Streams and Flink for near real-time recommendation engines. The windowing semantics in Flink are far superior. Here's what I learned...",
    "Built a multimodal search engine that combines text embeddings with image features using Qwen3-VL. The fused vectors give 23% better recall than text-only. #VectorSearch",
    "Our team just hit the 1M users milestone! Scaling was possible thanks to Cassandra for writes and Milvus for vector similarity. Distributed systems FTW! 🚀",
    "Deep dive into Apache Kafka Connect: How we bridged Cassandra CDC events into our Flink pipeline without writing a single line of code. Thread 🧵",
    "OpenAI's new embedding model is impressive, but fine-tuning sentence-transformers on domain data still wins for specialized search. Benchmarks inside.",
    "Just finished reading 'Designing Data-Intensive Applications'. If you work in data engineering, this is THE book. My top 5 takeaways...",
    "Migrated our entire ML inference stack from batch to streaming with Flink. Latency dropped from 2hrs to 200ms. The architecture diagram is beautiful.",
    "Hot take: Most companies don't need a data lake. A well-designed Postgres + Redis + Kafka setup handles 90% of use cases at a fraction of the cost.",
    "Launched my new open-source project: VectorFlow — a framework for building production vector search pipelines. Star it on GitHub! ⭐",
    "The secret to high-performance Kafka consumers: batching, compression, and proper partition key design. Here's our playbook for processing 1B messages/day.",
    "PyFlink tip: Using RocksDB state backend with incremental checkpointing reduced our checkpoint time from 30s to 2s. Game changer for exactly-once semantics.",
    "Why we chose Milvus over Pinecone for our vector database: cost, self-hosting flexibility, and IVF_FLAT index performance. Full comparison inside.",
    "Built a content moderation pipeline using multimodal AI + Flink. Process images + text together for 99.5% accuracy. Way better than text-only NLP.",
    "Sharing our team's Kubernetes deployment patterns for Flink: Job mode vs Application mode, resource management, and auto-scaling strategies.",
    "The future of search is multi-modal. Text + Image + Audio embeddings in a single vector space. We're building this at scale with Apache Flink.",
    "Debugging distributed systems is an art. Here are my top 10 tools: Jaeger, Grafana, Prometheus, DataDog, PagerDuty, Kibana, Loki, Tempo, Pyroscope, k9s.",
    "Excited to announce our new paper on cross-modal retrieval using fused attention vectors. Accepted at NeurIPS 2024! 🎉 Preprint link in comments.",
    "How we handle schema evolution in Kafka with Avro and Schema Registry. Zero downtime, backward compatible changes. The right way to do it.",
    "Just finished a 48-hour hackathon. Built an AI assistant that searches across code, docs, and Slack using vector embeddings. Won first place! 🏆",
]

ALL_TAGS = [
    "AI", "MachineLearning", "DataScience", "Python", "Cloud", "Kafka", "Flink",
    "DeepLearning", "NLP", "ComputerVision", "MLOps", "DataEngineering", "VectorSearch",
    "OpenSource", "Kubernetes", "DevOps", "SystemDesign", "DistributedSystems",
    "Streaming", "RealTime", "Startup", "TechCulture", "Innovation", "Engineering"
]

POST_TYPES = ["Original", "Repost", "Share"]
VISIBILITIES = ["PUBLIC", "CONNECTIONS", "PRIVATE"]


def seed_cassandra(n=2000):
    """Seed Cassandra with diverse posts + media"""
    
    # Clear old data
    session.execute("TRUNCATE TABLE media_by_id")
    session.execute("TRUNCATE TABLE post_by_id")
    
    total_media = 0
    print(f"🔄 Seeding Cassandra with {n} posts...")
    
    for i in range(n):
        p_id = uuid.uuid4()
        a_id = uuid.uuid4()
        
        # Random timestamps in last 30 days
        days_ago = random.randint(0, 30)
        ts = datetime.now() - timedelta(days=days_ago, hours=random.randint(0, 23), minutes=random.randint(0, 59))
        
        # Media: ~60% of posts have images (1-3 images each)
        m_ids = []
        if random.random() > 0.4:
            num_images = random.randint(1, 3)
            for _ in range(num_images):
                m_id = uuid.uuid4()
                m_ids.append(m_id)
                total_media += 1
                session.execute("""
                    INSERT INTO media_by_id (media_id, gcs_url, media_type)
                    VALUES (%s, %s, %s)
                """, (m_id, random.choice(REAL_IMAGES), random.choice(["image/jpeg", "image/png", "image/webp"])))
        
        # Content: pick and vary
        content = random.choice(POST_CONTENTS)
        tags = random.sample(ALL_TAGS, random.randint(1, 4))
        
        session.execute("""
            INSERT INTO post_by_id (
                post_id, actor_id, content, post_type, visibility, 
                is_deleted, media_ids, tags, created_at, updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            p_id, a_id, content,
            random.choice(POST_TYPES), random.choice(VISIBILITIES),
            False, m_ids, tags, ts, ts
        ))
        
        if (i + 1) % 500 == 0:
            print(f"  ... {i + 1}/{n} posts seeded")
    
    # Verify counts
    post_count = session.execute("SELECT COUNT(*) FROM post_by_id").one()[0]
    media_count = session.execute("SELECT COUNT(*) FROM media_by_id").one()[0]
    
    print(f"✅ Cassandra seeded: {post_count} posts, {media_count} media objects")
    return post_count


if __name__ == "__main__":
    seed_cassandra()
    cluster.shutdown()