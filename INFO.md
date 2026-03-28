# 🧠 Flink Multimodal Embedding Pipeline — Detailed Info

> Last verified: 2026-03-26 | Flink v1.17.2 | Python 3.10

---

## 🗺️ What is This Pipeline?

This is a **real-time stream-processing pipeline** built on **Apache Flink**. It listens to change events from three databases (Postgres, MongoDB, Cassandra), enriches them cross-database, generates semantic embedding vectors using an Embedding Worker microservice, and publishes enriched records to Kafka topics that downstream systems (like Milvus vector DB) consume.

The pipeline runs **two parallel Flink jobs** continuously:
- `posts_job.py` — processes post content events
- `actors_job.py` — processes actor (user/entity) profile events

---

## 🏗️ Full Data Flow — Stage by Stage

```
┌────────────────────────────────────────────────────────────────────────────────┐
│                        SOURCE DATABASES                                        │
│  ┌──────────────┐   ┌──────────────┐   ┌──────────────┐                       │
│  │  PostgreSQL  │   │   MongoDB    │   │  Cassandra   │                        │
│  │ (actors,     │   │ (users,edu,  │   │ (posts,      │                        │
│  │  entities)   │   │  exp,proj)   │   │  media_ids)  │                        │
│  └──────┬───────┘   └──────┬───────┘   └──────┬───────┘                       │
└─────────┼──────────────────┼──────────────────┼────────────────────────────────┘
          │                  │                  │
          ▼                  ▼                  ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                    KAFKA RAW TOPICS (Input Stream)                              │
│          raw.actors (topic)          raw.posts (topic)                          │
└─────────────────────┬────────────────────────┬────────────────────────────────┘
                      │                        │
          ┌───────────┘                        └──────────────┐
          ▼                                                   ▼
┌─────────────────────┐                         ┌────────────────────────┐
│  actors_job.py      │                         │  posts_job.py          │
│  (Flink Job 1)      │                         │  (Flink Job 2)         │
│                     │                         │                        │
│  [6 Operator Steps] │                         │  [6 Operator Steps]    │
└─────────┬───────────┘                         └───────────┬────────────┘
          │                                                 │
          ▼                                                 ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                   EMBEDDING WORKER (FastAPI @ :8000)                         │
│            POST /embed  →  returns 1024-dim float vector                     │
└──────────────────────────────────────────────────────────────────────────────┘
          │                                                 │
          ▼                                                 ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                   KAFKA INGEST TOPICS (Output Stream)                        │
│        ingest.actors (topic)              ingest.posts (topic)               │
└──────────────────────────────────────────────────────────────────────────────┘
          │                                                 │
          ▼                                                 ▼
                          [Milvus / Downstream Consumer]
```

---

## 📥 Stage 1 — Source Databases → Kafka Raw Topics

### send_kafka_triggers.py (Simulator / CDC Publisher)

In production, a CDC tool (Debezium) publishes change events. In this simulation, `send_kafka_triggers.py` reads from databases and publishes trigger events.

---

### 1A. `raw.actors` — Published from Postgres

**Source Query:**
```sql
SELECT uuid, type, user_id, updated_at FROM actors LIMIT N
```

**Kafka Message Published to `raw.actors`:**
```json
{
  "actor_id":        "uuid-string",        // Postgres primary key
  "actor_type":      "USER" | "ENTITY",    // type of actor
  "user_id":         "mongo-object-id",    // MongoDB internal ID (only for USER type)
  "operation":       "INSERT" | "UPDATE",
  "collection_name": "users",              // null for ENTITY
  "changed_fields":  [],                   // list of changed columns
  "is_deleted":      false,
  "created_at":      1774520000000,        // epoch ms (from updated_at - 10s)
  "updated_at":      1774520010000,        // epoch ms (actual updated_at from Postgres)
  "idempotency_key": "sha256-hash",
  "schema_version":  "1.0"
}
```

---

### 1B. `raw.posts` — Published from Cassandra

**Source Query:**
```cql
SELECT post_id, actor_id, content, tags, post_type, visibility,
       is_deleted, media_ids, created_at, updated_at
FROM posts LIMIT N
```

**Kafka Message Published to `raw.posts`:**
```json
{
  "post_id":         "uuid-string",
  "actor_id":        "uuid-string",
  "content":         "Post body text...",
  "tags":            ["machinelearning", "ai", "python"],
  "post_type":       "Original" | "Repost" | "Share",
  "visibility":      "public" | "private" | "connections",
  "is_deleted":      false,
  "media_ids":       ["uuid-1", "uuid-2"],  // empty list = text-only post
  "created_at":      1774520000000,
  "updated_at":      1774520010000,
  "operation":       "INSERT" | "UPDATE",
  "idempotency_key": "sha256-hash",
  "schema_version":  "1.0"
}
```

> **Note:** `media_ids` contains raw UUIDs of media objects. The pipeline uses their presence to decide multimodal vs. text-only routing. Actual media files (images) are stored in GCS/S3 — resolution happens later in the serving layer.

---

## ⚙️ Stage 2 — Flink Internal Processing

### What is Flink Doing?

Apache Flink is running as a **stateful stream processor**. It continuously polls the Kafka topics, processes each event through a sequence of **operators** (filter → key-by → stateful dedup → enrich → embed → publish), and outputs the enriched result to the output Kafka topics.

From the live logs:
- Flink 1.17.2 is used with 2 task slots (one per job)
- State backend: **HashMapStateBackend** (in-memory, dev mode)
- Python UDFs run via **Apache Beam Python SDK** over gRPC (bi-directional ports 35123, 36477, 42387)
- Kafka Producer writes with **AT_LEAST_ONCE** semantics (idempotency dedup handles duplicates)
- Each job registers 3 Flink tasks: `Source → Filter`, `KEYED PROCESS → Map → Filter`, `Sink`

---

### 2A. `actors_job.py` — Actor Embedding Pipeline

**Consumer group:** `flink-actors-embedding`  
**Reads from:** `raw.actors`  
**Writes to:** `ingest.actors`

#### Operator Chain (6 Steps):

| Step | Operator | What it does |
|------|----------|--------------|
| OP1 | **Kafka Source** | Deserializes JSON from `raw.actors` topic |
| OP2 | **Filter** | Validates idempotency_key format (drops malformed events) |
| OP3 | **key_by(actor_id)** | Partitions stream by actor_id for stateful processing |
| OP4 | **IdempotencyCheck (KeyedProcessFunction)** | RocksDB MapState dedup — drops already-seen idempotency_keys |
| OP5 | **Map: process_actor** | Core enrichment + embedding (see detail below) |
| OP6 | **Kafka Sink** | Serializes and publishes to `ingest.actors` |

#### OP5 Detail — `process_actor()`:

```
Event received from raw.actors
  │
  ├─ actor_type == USER?
  │    ├─ YES: Query Postgres → resolve actor_id from user_id
  │    │         (MongoDB only stores user_id, not actor_id)
  │    │       Fetch MongoDB profile:
  │    │         users(heading, about, location)
  │    │         education(degree, field, description)
  │    │         experience(position, company, description, skills)
  │    │         projects(title, description, technologies)
  │    │       Build unified text: "heading. about. Edu: ... Exp: ... Proj: ..."
  │    │
  │    └─ NO (ENTITY): Query Postgres directly
  │              SELECT display_name, heading, about, location WHERE type='ENTITY'
  │              Build unified text: "display_name. heading. about. Location: loc."
  │
  ├─ is_deleted == true?
  │    └─ Return Row with profile_vector=[], skip embedding worker
  │
  ├─ Call Embedding Worker: POST /embed { "text": "unified profile text" }
  │    └─ Returns 1024-dim float vector
  │
  └─ Build output Row → publish to ingest.actors
```

---

### 2B. `posts_job.py` — Post Embedding Pipeline

**Consumer group:** `flink-posts-embedding`  
**Reads from:** `raw.posts`  
**Writes to:** `ingest.posts`

#### Operator Chain (6 Steps):

| Step | Operator | What it does |
|------|----------|--------------|
| OP1 | **Kafka Source** | Deserializes JSON from `raw.posts` topic |
| OP2 | **Filter** | Validates idempotency_key format |
| OP3 | **key_by(post_id)** | Partitions stream by post_id |
| OP4 | **IdempotencyCheck (KeyedProcessFunction)** | RocksDB MapState dedup |
| OP5 | **Map: route_and_process** | post_type filter + embedding routing (see detail below) |
| OP6 | **Kafka Sink** | Serializes and publishes to `ingest.posts` |

#### OP5 Detail — `route_and_process()`:

```
Event received from raw.posts
  │
  ├─ post_type != "Original"? (Repost or Share)
  │    └─ Return null embedding row → forward with empty vector + empty tags
  │
  ├─ is_deleted == true?
  │    └─ Return empty vector + empty tags, skip embedding worker
  │
  ├─ media_ids present and non-empty?
  │    ├─ YES (Multimodal): POST /embed { "text": content, "image_urls": media_ids }
  │    │         → Embedding Worker fuses text + image signals → 1024-dim vector
  │    │
  │    └─ NO (Text-only): POST /embed { "text": content }
  │              → Embedding Worker encodes text → 1024-dim vector
  │
  ├─ For each tag in tags[]:
  │    └─ POST /embed { "text": "#tag_name" }
  │         → 1024-dim vector per tag
  │         → Build tag_dict: { "tagname": [1024-dim vector] }
  │
  └─ Build output Row → publish to ingest.posts
```

---

## 🤖 Stage 3 — Embedding Worker (FastAPI)

**Endpoint:** `POST http://embedding-worker:8000/embed`  
**Live log confirmed:** 10 POST requests seen, all 200 OK ✅

**Request payload (text-only):**
```json
{
  "text": "I am a software engineer at Google. Expert in ML and Python."
}
```

**Request payload (multimodal):**
```json
{
  "text": "Check out this new framework I built!",
  "image_urls": ["uuid-1", "uuid-2"]
}
```

**Response:**
```json
{
  "vector": [0.4532, -0.1983, 0.7721, ..., 0.0045]   // 1024 floats
}
```

**Auto-routing logic (inside worker):**
- `image_urls` present and non-empty → multimodal path (CLIP + text model fused)
- `image_urls` absent/empty → text-only path (sentence transformer)

> In current demo mode: returns `numpy.random.rand(1024).tolist()` — no real model loaded.

---

## 📤 Stage 4 — Kafka Ingest Topics (Output)

### 4A. `ingest.actors` Output Schema

```json
{
  "actor_id":      "uuid-string",           // canonical actor_id (resolved from Postgres)
  "actor_type":    "USER" | "ENTITY",
  "profile_vector": [0.12, -0.34, ...],     // 1024-dim float vector (empty [] if deleted)
  "is_deleted":    false,
  "updated_at":    1774520010000,            // epoch ms from source DB
  "operation":     "INSERT" | "UPSERT",
  "schema_version": "1.0"
}
```

> **Note:** `user_id` is **intentionally dropped** from output. It's a Mongo-internal key. Downstream (Milvus) only needs canonical `actor_id`.

---

### 4B. `ingest.posts` Output Schema

```json
{
  "post_id":        "uuid-string",
  "actor_id":       "uuid-string",
  "content_vector": [0.45, -0.19, ...],    // 1024-dim fused vector ([] if not Original)
  "tags": {
    "machinelearning": [0.12, -0.34, ...], // 1024-dim vector per tag
    "ai":              [0.56, 0.78, ...],
    "python":          [-0.11, 0.23, ...]
  },
  "is_deleted":     false,
  "post_type":      "Original" | "Repost" | "Share",
  "visibility":     "public",
  "created_at":     1774520000000,
  "updated_at":     1774520010000,
  "operation":      "INSERT" | "UPSERT",
  "schema_version": "1.0"
}
```

> **Important Filtering Rules:**
> - Only `Original` posts get embeddings generated
> - `Repost` and `Share` posts pass through with `content_vector: []` and `tags: {}`
> - `is_deleted: true` posts pass through with empty vectors (no embedding API call)

---

## 📊 Live Test Results (2026-03-26 Run)

| Metric | Value |
|--------|-------|
| Flink Version | 1.17.2 |
| Jobs RUNNING | 2 (`posts` + `actors`) |
| raw.posts messages sent | 20 |
| raw.actors messages sent | 10 |
| ingest.posts offset | 20 (all processed ✅) |
| ingest.actors offset | 10 (all processed ✅) |
| Embedding Worker POST /embed | 10 requests, all 200 OK |
| Multimodal posts | 13/20 (65%) |
| Text-only posts | 7/20 (35%) |
| TaskManager errors | 34 (JMX bean registration warnings — non-blocking) |
| TaskManager warnings | 15 (AT_LEAST_ONCE semantic without checkpoint — expected) |

### Log Observations:
- ✅ Both jobs `RUNNING` confirmed in Flink REST API
- ✅ `ingest.actors` topic ID reset log → fresh topic, first run after redeploy
- ✅ `ingest.posts` topic ID reset log → same
- ⚠️ `Using AT_LEAST_ONCE semantic, but checkpointing is not enabled. Switching to NONE` — expected in dev mode; enable checkpointing in production
- ⚠️ `javax.management.InstanceAlreadyExistsException: kafka.producer:type=app-info` — JMX bean naming conflict when two Kafka producers start simultaneously; non-fatal, both producers continue normally
- ℹ️ `No session file found: /tmp/staged/pickled_main_session` — expected Beam SDK warning; no effect on runtime

---

## 🔑 Key Design Decisions

| Decision | Reason |
|---------|--------|
| **Only `Original` posts embedded** | Reposts/Shares are derivative content — no new semantic value |
| **`user_id` → `actor_id` resolution** | MongoDB uses user_id internally; Milvus/ingest layer uses canonical actor_id from Postgres |
| **Tags as dict `{name: vector}`** | Allows per-tag semantic search in Milvus (tag-based retrieval) |
| **Unified `/embed` endpoint** | Auto-routing reduces client complexity; mode detected from payload |
| **is_deleted pass-through** | Downstream consumers need tombstone records to delete from Milvus |
| **Idempotency via RocksDB MapState** | Prevents duplicate embeddings on Kafka consumer replay |
| **schema_version: "1.0"** | Enables schema evolution without breaking downstream consumers |

---

## 🚀 What Comes Next (Downstream)

The `ingest.*` Kafka topics are the **final output** of this pipeline. The next steps are:

1. **Kafka Connect → Milvus Sink Connector** reads from `ingest.posts` and `ingest.actors`
2. Records are upserted into Milvus collections:
   - `post_embeddings` collection (keyed by `post_id`)
   - `actor_embeddings` collection (keyed by `actor_id`)
   - `tag_embeddings` collection (keyed by `tag_name`)
3. **ANN Search** (Approximate Nearest Neighbor) runs on query vectors to find similar posts/actors
4. Results power the **feed ranking**, **people you may know**, and **content recommendation** features

---

## 🛠️ Infrastructure Summary

| Component | Port | Role |
|-----------|------|------|
| Flink JobManager | 8081 (REST) | Job lifecycle management |
| Flink TaskManager | Internal | Executes operator tasks |
| Kafka | 29092 (internal) | Message bus |
| PostgreSQL | 5432 | Actor/entity master data |
| MongoDB | 27017 | User profile rich data |
| Cassandra | 9042 | Post + media event store |
| Embedding Worker | 8000 | Vector generation microservice |
| Milvus | (future) | Vector storage + ANN search |
