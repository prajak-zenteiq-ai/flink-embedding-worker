**EMBEDDING PIPELINE**

LOW LEVEL DESIGN

_Posts · Actors (Users & Entities) · Feed Algorithm — End-to-End_

| Property | Value |
| --- | --- |
| Document Type | Low Level Design (LLD) — Final |
| System | Embedding Pipeline — Posts & Actors (Users + Entities) — Feed Algorithm |
| Version | v3.0 — Actor Unification Update |
| Date | March 2026 |
| Status | Final |
| Model | AhmedxSaad/Qwen3-VL-Embedding-2B-Q4_K_M-GGUF |

**▲ CHANGED from v2.0 ★ NEW in v3.0**

# 1\. Purpose, Scope & Architecture

## 1.1 Purpose

This is the complete Low Level Design for the Embedding Pipeline. It covers every component from service API write through Kafka, Flink, embedding inference, and Milvus storage. It is the authoritative implementation reference.

| ▲ CHANGED v3.0 update: raw.users and the Users Flink job are replaced by a unified raw.actors topic and Actors Flink job. Both User and Entity profile changes are published to raw.actors. The Flink job branches on actor_type to fetch profile data from MongoDB (USER) or Postgres actors table (ENTITY). All downstream topics, collections, and schemas are renamed accordingly. |
| --- |

## 1.2 Architecture

| Post Pipeline | Actor Pipeline |
| --- | --- |
| Cassandra post_service.post_by_id | MongoDB users · education · experience · projects + Postgres actors table (ENTITY path) |
| ↓ Direct Kafka Publish (Post Service) | ↓ Direct Kafka Publish (User Service + Entity Service) Both resolve actor_id from Postgres before publishing |
| Kafka · Raw Layer (7-day retention) raw.posts | key: post_id (UUIDv4) | Kafka · Raw Layer (7-day retention) raw.actors | key: actor_id (UUIDv4) |
| ↓ | ↓ |
| Kubeflow KFP · Flink Jobs + Embedding Worker Dedup · Embed (posts: text+image_urls) · INSERT/UPSERT passthrough | Kubeflow KFP · Flink Actors Job + Embedding Worker Dedup · Branch on actor_type · MongoDB fetch (USER) or Postgres fetch (ENTITY) · profile embed · INSERT/UPSERT routing |
| ↓ | ↓ |
| Kafka · Ingest Layer (3-day retention) ingest.posts | key: post_id (UUIDv4) | Kafka · Ingest Layer (3-day retention) ingest.actors | key: actor_id (UUIDv4) |
| ↓ Milvus Kafka Sink Connectors | ↓ Milvus Kafka Sink Connectors |
| posts_vecs · tag_vocabulary Content vectors · Global tag vocabulary | actors_vecs IVF_FLAT · COSINE · profile vector USER + ENTITY actors |
| ↓ ANN Queries — is_deleted == false mandatory | ↓ ANN Queries — is_deleted == false mandatory |
| Feed Algorithm posts_vecs · tag_vocabulary · actors_vecs |  |

## 1.3 Component Summary

| Component | Role | Technology |
| --- | --- | --- |
| Post Service API | Writes posts to Cassandra. Publishes PostEvent to raw.posts synchronously. | Application service |
| User Service API | Writes user data to MongoDB. Looks up actor_id from Postgres actors table. Publishes ActorEvent (actor_type=USER) to raw.actors synchronously. | Application service |
| Entity Service API | Writes entity data to Postgres. Looks up actor_id from Postgres actors table. Publishes ActorEvent (actor_type=ENTITY) to raw.actors synchronously. | Application service |
| Kafka Raw Layer | raw.posts (7-day) and raw.actors (7-day). Durable buffer between service APIs and Flink. | Apache Kafka |
| Flink Job — Posts | Dedup · image fetch · content embed · tags embed · INSERT/UPSERT routing → ingest.posts. | Apache Flink on KFP |
| Flink Job — Actors | Dedup · branch on actor_type · MongoDB 4-collection fetch (USER) or Postgres actors fetch (ENTITY) · profile embed · INSERT/UPSERT routing → ingest.actors. | Apache Flink on KFP |
| Embedding Worker | /embed (text) · /embed_multimodal (text+image). Returns vector[1024] L2-normalised. | llama.cpp · Qwen3-VL GGUF |
| Kafka Ingest Layer | ingest.posts and ingest.actors (3-day). Durable buffer between Flink and Milvus Sink Connectors. | Apache Kafka |
| Sink — posts_vecs | ingest.posts → Milvus posts_vecs (content vectors). | Milvus Kafka Sink Connector |
| Sink — tag_vocabulary | Flink Posts Op 5 writes new tags directly to Milvus tag_vocabulary (scalar search + insert). No Sink Connector. | Flink direct Milvus write |
| Sink — actors_vecs | ingest.actors → Milvus actors_vecs (profile vectors for USER and ENTITY actors). | Milvus Kafka Sink Connector |
| Milvus | posts_vecs · tag_vocabulary · actors_vecs. IVF_FLAT · COSINE. | Milvus |

## 1.4 Scope

| # | Section | Content |
| --- | --- | --- |
| 2 | Kafka Infrastructure | Topics, broker config, producer config |
| 3 | Direct Kafka Publish | Publish flows, raw.posts and raw.actors Avro schemas, actor_id resolution |
| 4 | Flink Job — Posts | Full operator chain including image fetch and soft-delete handling |
| 5 | Flink Job — Actors | Full operator chain including actor_type branch, MongoDB fetch (USER), Postgres fetch (ENTITY) |
| 6 | Embedding Worker | API contract, /embed, /embed_multimodal, L2 normalisation |
| 7 | Flink State & Checkpointing | RocksDB config, keyed state TTL |
| 8 | Ingest Layer | ingest.posts and ingest.actors schemas, Sink Connector configs |
| 9 | Milvus Collections | All collection schemas, indexes, Python DDL |
| 10 | Image Embedding | GCS fetch flow, multimodal embedding, Feed Algorithm implications |
| 11 | Tags Embedding Strategy | tag_vocabulary — global tag store |
| 12 | Operation Routing | INSERT vs UPSERT end-to-end |
| 13 | Soft-Delete Strategy | Flag-flip only for posts; re-embed for actors |
| 14 | End-to-End Data Flows | Happy paths and latency budget |
| 15 | Error Handling & DLQs | Error matrix, DLQ envelope, recovery runbook |
| 16 | Scaling & Resources | Pod specs and HPA triggers |
| 17 | Shared Utility Library | normalise_vector() |
| 18 | Non-Functional Requirements | Targets and how met |

# 2\. Kafka Infrastructure

## 2.1 Broker & Topic Configuration

| Topic | Layer | Partitions | RF | Retention | Partition Key |
| --- | --- | --- | --- | --- | --- |
| raw.posts | Raw | 1 (→3 prod) | 1 (→2) | 7 days | post_id UUIDv4 |
| raw.actors | Raw | 1 (→3 prod) | 1 (→2) | 7 days | actor_id UUIDv4 (replaces raw.users keyed by user_id) |
| ingest.posts | Ingest | 1 (→3 prod) | 1 (→2) | 3 days | post_id UUIDv4 |
| ingest.actors | Ingest | 1 (→3 prod) | 1 (→2) | 3 days | actor_id UUIDv4 (replaces ingest.users) |
| dlq.posts | DLQ | 1 | 1 | 7 days | — |
| dlq.actors | DLQ | 1 | 1 | 7 days | replaces dlq.users |
| NOTE Partitions cannot be increased without breaking per-entity hash-based ordering. Any increase requires a maintenance window + Flink consumer group reset. |
| --- |

## 2.2 Producer Configuration (All Services)

| Parameter | Value | Rationale |
| --- | --- | --- |
| acks | all | Broker acks only after all ISR replicas written. No silent loss. |
| enable.idempotence | true | Prevents broker-level duplicates on producer retry. |
| delivery.timeout.ms | 5000 | API blocks max 5s for broker ack. Failure → 500 to client. |
| retries | 3 | Producer retries transient broker errors before surfacing to service. |
| compression.type | snappy | Reduces message size on wire and in Kafka storage. |
| linger.ms | 5 | Minimal batching. Negligible latency overhead. |
| key.serializer | StringSerializer | UUIDv4 string partition key. |
| value.serializer | KafkaAvroSerializer | Avro + Schema Registry on all topics. |
| NOTE created_at and updated_at are non-nullable in all Avro schemas. Messages missing these fields are rejected at the producer before entering Kafka. |
| --- |

# 3\. Direct Kafka Publish

## 3.1 Strategy & Failure Contract

| Property | Detail |
| --- | --- |
| Publish timing | Synchronous, inline with the API request handler. No outbox table, no poller, no change stream. |
| On Kafka success | API returns 200 / 201. |
| On Kafka failure | API returns 500 / 503. Client retries full request. DB write is upsert — safe to re-execute. |
| Deduplication | Flink idempotency key check handles duplicates from client retries. |
| actor_id resolution failure | If Postgres actors lookup fails (actor row not found or DB unreachable), the service returns 503. The message is NOT published to Kafka with a null actor_id. The client must retry the full request. |
| Accepted risk | If client does not retry after 500, entity exists in DB but Milvus is never updated. Reconciliation job recommended (out of scope). |

## 3.2 Idempotency Key

| idempotency_key = SHA-256( actor_id + updated_at )actor_id — UUID string (xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx)from Postgres actors.uuid — same for USER and ENTITYupdated_at — Unix milliseconds as decimal stringResult — 64-char lowercase hex string |
| --- |
| ★ NEW actor_id used in the idempotency key is actors.uuid (UUIDv4) for both USER and ENTITY types. The BigInteger actors.id is the internal PK; actors.uuid is the external/Kafka identity. |
| --- |

## 3.3 raw.posts — Message Schema

**Topic:** raw.posts · **Partition key:** post\_id (UUIDv4)

| Field | Type | Description |
| --- | --- | --- |
| post_id | string UUID | UUIDv4 from Cassandra. Kafka partition key. |
| actor_id | string UUID | UUIDv4 of the post author. Maps to actors.uuid in Postgres. |
| operation | enum INSERT|UPDATE | INSERT on create. UPDATE on any change including soft-delete. |
| content | string | Full post body. No length cap — model handles context natively. |
| tags | array<string> | Tag strings. Empty array if none. Flink joins as comma-string for ingest layer. |
| image_urls | array<string> | Validated GCS image URLs resolved by the Post Service API before publishing. Empty array for text-only posts. Passed directly to Embedding Worker — no Flink Cassandra lookup needed. |
| post_type | string | From Cassandra post_type. |
| visibility | string | Post visibility setting. |
| is_deleted | boolean | Default false. true on soft-delete. Flink treats all events identically — always embeds and emits full schema regardless of this flag. |
| created_at | long (ts-ms) | Non-nullable. Unix milliseconds. |
| updated_at | long (ts-ms) | Non-nullable. Used in idempotency_key. |
| idempotency_key | string | SHA-256(post_id + updated_at). 64-char hex. Flink dedup key. |
| schema_version | string | '1.0'. Forward compatibility. |
| NOTE The Post Service API resolves media_ids to GCS URLs before publishing. This eliminates all Cassandra lookups from the Flink Posts job. |
| --- |

## 3.4 raw.actors — Message Schema

| ▲ CHANGED raw.actors replaces raw.users. Both User Service and Entity Service publish to this single topic. The actor_id (actors.uuid from Postgres) is the Kafka partition key for all messages. user_id is carried only for USER-type messages and is nullable/absent for ENTITY-type messages. |
| --- |

**Topic:** raw.actors · **Partition key:** actor\_id (UUIDv4)

| Field | Type | Nullable | Description |
| --- | --- | --- | --- |
| actor_id | string UUID | No | UUIDv4 from Postgres actors.uuid. Kafka partition key. Universal identity for USER and ENTITY. |
| actor_type | enum USER|ENTITY | No | Signals which profile fetch path Flink must use. USER → MongoDB 4-collection fetch. ENTITY → Postgres actors table fetch. Set by the publishing service before Kafka publish. |
| user_id | string (24-char) | Yes | MongoDB User ObjectId (_id). Populated only when actor_type = USER. NULL / absent for ENTITY. Flink uses this to query MongoDB. Must not appear in any downstream (ingest.actors) message. |
| operation | enum INSERT|UPDATE | No | INSERT on new document/entity. UPDATE on any change. |
| collection_name | string | Yes | Which MongoDB collection fired: users | education | experience | projects. Populated only when actor_type = USER. NULL for ENTITY. Observability only — Flink always re-fetches all 4 collections for USER. |
| changed_fields | array<string> | Yes | Changed field names. Observability only — Flink always re-fetches full profile. |
| is_deleted | boolean | No | Default false. Meaningful on users collection events (USER) or entity update events (ENTITY). |
| created_at | long (ts-ms) | No | Non-nullable. From source record created_at. |
| updated_at | long (ts-ms) | No | Non-nullable. Used in idempotency_key. |
| idempotency_key | string | No | SHA-256(actor_id + updated_at). 64-char hex. Flink dedup key. |
| schema_version | string | No | '1.0'. Forward compatibility. |

## 3.5 actor\_id Resolution — Service Responsibility

| ★ NEW Both User Service and Entity Service MUST resolve actor_id from Postgres before publishing. This is a pre-publish step. Flink receives actor_id already populated — it does not perform the user_id → actor_id mapping. |
| --- |

### User Service — actor\_id Lookup

Before publishing to raw.actors, the User Service executes:

| -- Lookup using MongoDB ObjectId stored in actors.user_idSELECT uuid AS actor_idFROM actorsWHERE user_id = $mongo_object_id -- 24-char hex stringAND type = 'USER';-- Index used: idx_actors_user_id (partial, WHERE user_id IS NOT NULL) |
| --- |

### Entity Service — actor\_id Lookup

Before publishing to raw.actors, the Entity Service executes:

| -- Lookup using Entity UUID stored in actors.entity_idSELECT uuid AS actor_idFROM actorsWHERE entity_id = $entity_uuid -- UUID of the Entity rowAND type = 'ENTITY';-- Index used: idx_actors_entity_id (partial, WHERE entity_id IS NOT NULL) |
| --- |

## 3.6 MongoDB Collection — Field Name Mapping (USER path only)

| NOTE CRITICAL: MongoDB collections use inconsistent foreign key names. Flink resolves all to actor_id via the user_id field carried in the raw.actors message. |
| --- |
| Collection | MongoDB Field | Case | Resolved to |
| --- | --- | --- | --- |
| users | _id | own PK | actor_id (via raw.actors.user_id lookup) |
| education | userId | camelCase | actor_id |
| experience | user_id | snake_case | actor_id |
| projects | userId | camelCase | actor_id |

# 4\. Flink Job — Posts

This section is unchanged from v2.0. Included here for completeness.

## 4.1 Job Configuration

| Parameter | Value |
| --- | --- |
| Consumer group | flink-posts-embedding |
| Input / Output topics | raw.posts → ingest.posts |
| Parallelism | 1 (scale via HPA on Kafka consumer lag) |
| Checkpoint interval | 10s · RocksDB incremental · object storage (S3/GCS) |
| Delivery guarantee | AT_LEAST_ONCE — idempotency key + Milvus insert/upsert ensure exactly-once effect |
| AsyncIO concurrency | 100 in-flight per thread · ordered mode · 30s timeout |
| External dependencies | Embedding Worker (HTTP) + Milvus tag_vocabulary (Milvus SDK — scalar search + direct insert for new tags). No Cassandra or GCS from Flink. |
| Offset commit | After successful ingest.posts publish only |

## 4.2 Operator Chain

### Op 1 — Kafka Source

Reads raw.posts keyed by post\_id (UUIDv4). All events for the same post arrive in partition order.

### Op 2 — Deserialise & Validate

Parses Avro → PostEvent struct. Validates: post\_id is UUIDv4 · operation is INSERT or UPDATE · content non-null · created\_at/updated\_at positive int64 · idempotency\_key is 64-char hex. On failure → dlq.posts, discard, continue.

### Op 3 — Idempotency Check

Keyed state MapState<String,String> { idempotency\_key → processed\_at }. TTL: 7 days. If found → silently discard. If new → store and continue. Deduplicates client retries and Kafka at-least-once redeliveries.

### Op 4 — AsyncIO: Embedding Worker Call (Content)

Straight-through — every event (INSERT, UPDATE, soft-delete) follows the same path.

| Condition | Endpoint | Input | Output |
| --- | --- | --- | --- |
| image_urls[] empty | POST /embed | { text: content } | content_vector[1024] |
| image_urls[] non-empty | POST /embed_multimodal | { text: content, image_urls: [...] } | Fused content_vector[1024] |

Error: HTTP 429/503/504/timeout → backoff 1s→2s→4s → DLQ after 3rd. HTTP 400/422 → DLQ immediately.

### Op 5 — Tag Vocabulary Check & Insert

For each tag in PostEvent.tags\[\]:

• Query Milvus tag\_vocabulary by tag\_name (scalar equality). If found → skip.

• If not found → POST /embed { text: tag\_name } → tag\_vector\[1024\]. Generate vector\_id = new UUIDv4. Insert { tag\_name, vector\_id, tag\_vector } into tag\_vocabulary.

• Each unique tag embedded exactly once globally — reused across all posts.

• Failure: Milvus or embed failure → log warning, skip tag. Post event not failed.

### Op 6 — Assemble & Publish to ingest.posts

operation = INSERT (PostEvent INSERT) or UPSERT (PostEvent UPDATE). is\_deleted passed through. tags scalar only — no tags\_vector. Publish keyed by post\_id. raw.posts offset committed only after successful publish.

# 5\. Flink Job — Actors

| ▲ CHANGED This job replaces the former Flink Job — Users. It processes all actor profile events regardless of actor_type (USER or ENTITY). The operator chain branches at Op 4 based on actor_type. |
| --- |

## 5.1 Job Configuration

| Parameter | Value |
| --- | --- |
| Consumer group | flink-actors-embedding |
| Input / Output topics | raw.actors → ingest.actors |
| Parallelism | 1 (HPA on consumer lag) |
| Checkpoint interval | 10s · RocksDB · object storage |
| AsyncIO concurrency | 100 in-flight · ordered · 30s timeout (profile fetch + embedding) |
| Profile fetch strategy | Branched by actor_type. USER: all 4 MongoDB collections fetched concurrently. ENTITY: single Postgres actors row fetch. |
| Offset commit | After successful ingest.actors publish only |

## 5.2 Operator Chain

### Op 1 — Kafka Source

Reads raw.actors keyed by actor\_id (UUIDv4). All events for the same actor arrive in partition order.

### Op 2 — Deserialise & Validate

Parses Avro → ActorEvent struct. Validates:

• actor\_id is UUIDv4

• actor\_type is one of USER | ENTITY

• operation is INSERT or UPDATE

• created\_at / updated\_at are positive int64

• idempotency\_key is 64-char hex

• USER only: user\_id is non-null 24-char string

• USER only: collection\_name is one of users | education | experience | projects

On validation failure → dlq.actors, discard, continue.

### Op 3 — Idempotency Check

Keyed state MapState<String,String> { idempotency\_key → processed\_at }. Keyed by actor\_id. TTL: 7 days. If found → silently discard. If new → store and continue.

### Op 4 — AsyncIO: Branch by actor\_type

| ▲ CHANGED This is the primary change from v2.0. Op 4 branches on actor_type before fetching profile data. Both paths produce the same set of fields consumed by Op 5. |
| --- |

### Op 4A — USER path: Fetch All 4 MongoDB Collections

Triggered when actor\_type = USER. Uses user\_id from ActorEvent to query all 4 collections simultaneously.

| Collection | Fields Fetched | Foreign Key Used | FK Format |
| --- | --- | --- | --- |
| users | heading, about, location | _id | MongoDB ObjectId = ActorEvent.user_id |
| education | degree, field, description | userId | camelCase — same value as user_id |
| experience | company, position, description, skills[], location | user_id | snake_case — same value as user_id |
| projects | title, description, technologies[] | userId | camelCase — same value as user_id |

All 4 dispatched simultaneously. Any single fetch failure: backoff 1s→2s→4s. After 3rd → dlq.actors. collection\_name in ActorEvent is for logging only — Flink always re-fetches all 4 collections regardless.

### Op 4B — ENTITY path: Fetch Postgres actors Row

| ★ NEW No MongoDB fetch. The Postgres actors table already carries all denormalized fields needed for embedding. user_id is not used and must not be queried. |
| --- |

Triggered when actor\_type = ENTITY. Fetches a single row from Postgres using actor\_id.

| SELECT display_name,about,heading,locationFROM actorsWHERE uuid = $actor_id -- ActorEvent.actor_idAND type = 'ENTITY';-- Index used: idx_actors_entity_id via the uuid unique index-- location is pre-assembled as "city, country" at Actor row creation time-- user_type is always NULL for ENTITY — not fetched, not used in embed_text |
| --- |
| actors Column | Source (Entity table at sync time) | Used in embed_text |
| --- | --- | --- |
| display_name | entities.name | Yes |
| about | entities.description | Yes |
| heading | entities.category | Yes |
| location | entities.city + ', ' + entities.country (pre-assembled) | Yes |
| user_type | NULL — not applicable for ENTITY | No |

Fetch failure: backoff 1s→2s→4s. After 3rd → dlq.actors.

### Op 5 — Build embed\_text

| ▲ CHANGED embed_text construction is now unified across actor_type. Both USER and ENTITY use the same concatenation: display_name · heading · about · location. USER additionally appends education, experience, and projects from MongoDB. ENTITY uses Postgres actors fields only. |
| --- |

### Op 5A — USER embed\_text

| Priority | Source | Fields | Format |
| --- | --- | --- | --- |
| 1 — Highest | users (MongoDB) | heading, about, location | [heading]. [about]. [location]. |
| 2 | education (MongoDB) | degree, field, description | Education: [degree] in [field]. [description]. |
| 3 | experience (MongoDB) | company, position, description, skills[], location | Experience: [position] at [company], [location]. [description]. Skills: [s1, s2]. |
| 4 — Lowest | projects (MongoDB) | title, description, technologies[] | Projects: [title] — [description]. Technologies: [t1, t2]. |

### Op 5B — ENTITY embed\_text

Fields sourced entirely from the Postgres actors row fetched in Op 4B. No MongoDB data.

| Priority | actors Column | Format |
| --- | --- | --- |
| 1 — Highest | display_name | [display_name]. |
| 2 | heading | [heading]. |
| 3 | about | [about]. |
| 4 — Lowest | location | Location: [location]. |

All NULL / missing fields are skipped silently — their segment is omitted from embed\_text. No artificial truncation. Full embed\_text passed to worker. HTTP 422 (context overflow) → non-transient → dlq.actors.

### Op 6 — Route by is\_deleted

• is\_deleted = false → call Embedding Worker. Emit INSERT or UPSERT.

• is\_deleted = true → call Embedding Worker (profile re-embedded). Emit UPSERT with is\_deleted=true.

| NOTE Unlike posts, actor soft-delete DOES re-embed the profile. For USER, the embed_text is assembled from live MongoDB data which may have changed. For ENTITY, live Postgres actors data is used. The is_deleted flag is part of the same UPSERT. |
| --- |

### Op 7-8 — Embedding Worker · Assemble · Publish

POST /embed with embed\_text → profile\_vector\[1024\]. Assemble ingest.actors message. user\_id is dropped at this stage and must not appear in the ingest.actors message. Publish keyed by actor\_id. raw.actors offset committed after successful publish.

| ingest.actors Field | Type | Value |
| --- | --- | --- |
| actor_id | string UUIDv4 | From ActorEvent.actor_id. PK in actors_vecs. |
| actor_type | enum USER|ENTITY | Carried through for observability. Not stored in Milvus actors_vecs. |
| profile_vector | array<float>[1024] | L2-normalised profile embedding from Embedding Worker. |
| is_deleted | boolean | Passed through from ActorEvent. |
| operation | INSERT | UPSERT | INSERT for new actors. UPSERT for updates and soft-deletes. |
| schema_version | string | '1.0'. |

# 6\. Embedding Worker

Unchanged from v2.0. Included here for completeness.

## 6.1 Service Configuration

| Property | Value |
| --- | --- |
| Model | AhmedxSaad/Qwen3-VL-Embedding-2B-Q4_K_M-GGUF |
| Runtime | llama.cpp (GGUF runtime). Supports text-only and fused text+image. |
| Output dimensions | 1024 float32 · L2-normalised before return |
| Max context | Full model context window — no artificial cap. HTTP 422 on overflow. |
| Health check | GET /health → 200 OK. KFP readiness probe. Startup probe: 30s initial delay. |
| Min replicas | 2. HPA scale trigger: request queue depth > 200. |
| GPU | Strongly recommended. Qwen3-VL-2B without GPU will breach <1s Flink processing budget. |

## 6.2 Endpoints

### POST /embed — Text Only

| // Request{ "text": "...", "model": "AhmedxSaad/Qwen3-VL-Embedding-2B-Q4_K_M-GGUF", "request_id": "uuid" }// Response — HTTP 200{ "request_id": "uuid", "vector": [0.023, -0.104, ...], "dimensions": 1024, "normalised": true } |
| --- |

### POST /embed\_multimodal — Text + Image

| // Request{ "text": "...", "image_urls": ["https://storage.googleapis.com/..."], "model": "...", "request_id": "uuid" }// Response — same schema as /embed. Single FUSED vector[1024]. |
| --- |

## 6.3 HTTP Error Codes

| Status | Condition | Classification | Flink Action |
| --- | --- | --- | --- |
| 200 | Success | — | Use vector. Continue. |
| 400 | Malformed request | Non-transient | DLQ immediately. |
| 422 | Context overflow | Non-transient | DLQ immediately. |
| 429 | Rate limit | Transient | Backoff 1s→2s→4s. DLQ after 3rd. |
| 503 | Pod unavailable | Transient | Same backoff. |
| 504 | Timeout >30s | Transient | Same backoff. |

## 6.4 L2 Normalisation

| magnitude = sqrt( sum(v[i]^2 for i in range(1024)) )normalised = [ v[i] / magnitude for i in range(1024) ]# ||normalised||_2 = 1.0 → cosine similarity = dot product in Milvus IVF_FLAT COSINE |
| --- |
| ⚠ CRITICAL All ANN query vectors from the Feed Algorithm MUST be L2-normalised before calling Milvus. Use normalise_vector() from §17. |
| --- |

# 7\. Flink State & Checkpointing

| State | Job | Key | Value | TTL | Purpose |
| --- | --- | --- | --- | --- | --- |
| idempotency_state | Posts | post_id UUIDv4 | idempotency_key → processed_at | 7 days | Dedup retries and redeliveries |
| idempotency_state | Actors | actor_id UUIDv4 | idempotency_key → processed_at | 7 days | Dedup retries and redeliveries for both USER and ENTITY events |
| Checkpoint Parameter | Value | Rationale |
| --- | --- | --- |
| Backend | RocksDB incremental | Handles large keyed state. Incremental reduces I/O. |
| Interval | 10 seconds | Max re-processing on restart = 10s of events. |
| Storage | S3 / GCS object store | Durable. Decoupled from pod lifecycle. |
| Min pause | 5 seconds | Prevents checkpoint overhead dominating processing. |
| Timeout | 60 seconds | Checkpoint aborted and retried if not complete. |
| Max concurrent | 1 | Only one in-flight checkpoint at a time. |
| Retain on cancel | true | Enables manual recovery after job cancellation. |

# 8\. Ingest Layer

## 8.1 ingest.posts — Message Schema

**Topic:** ingest.posts · Partition key: post\_id (UUIDv4) · Consumed by Milvus Sink Connector

| Field | Type | Notes |
| --- | --- | --- |
| post_id | string UUIDv4 | PK in posts_vecs. |
| actor_id | string UUIDv4 | Author. Stored in posts_vecs for block-list filter. |
| content_vector | array<float>[1024] | Fused (text+image) or text-only. Always present. |
| tags | string | Comma-separated tags scalar. Always present. Per-tag vectors live in tag_vocabulary. |
| is_deleted | boolean | Soft-delete flag. |
| post_type | string | Pre-filter field in posts_vecs. |
| visibility | string | Pre-filter field in posts_vecs. |
| created_at | long (Unix ms) | Recency filter in ANN queries. |
| operation | INSERT | UPSERT | INSERT for new posts. UPSERT for updates and soft-deletes. |
| schema_version | string | Not stored in Milvus. |

## 8.2 ingest.actors — Message Schema

| ▲ CHANGED Replaces ingest.users. Carries profile vectors for both USER and ENTITY actors. user_id is never present in this schema — it is dropped by the Flink Actors job after profile fetch. |
| --- |

**Topic:** ingest.actors · Partition key: actor\_id (UUIDv4) · Consumed by Milvus actors\_vecs Sink Connector

| Field | Type | Notes |
| --- | --- | --- |
| actor_id | string UUIDv4 | PK in actors_vecs. Universal identity for USER and ENTITY. user_id is not carried — dropped by Flink after profile fetch. |
| actor_type | enum USER|ENTITY | For observability and potential downstream filtering. Not stored in Milvus actors_vecs schema (see §9). |
| profile_vector | array<float>[1024] | Aggregated actor profile embedding. L2-normalised. |
| is_deleted | boolean | Soft-delete flag. |
| operation | INSERT | UPSERT | INSERT for new actors. UPSERT for updates and soft-deletes. |
| schema_version | string | Not stored in Milvus. |

## 8.3 Sink Connector Configurations

| Config Key | posts_vecs | [CHG] actors_vecs |
| --- | --- | --- |
| name | milvus-posts-content-sink | milvus-actors-sink |
| topics | ingest.posts | ingest.actors |
| consumer.group.id | milvus-sink-posts-content | milvus-sink-actors |
| collection.name | posts_vecs | actors_vecs |
| vector.field | content_vector | profile_vector |
| batch.size | 50 | 50 |
| linger.ms | 4000 | 4000 |
| errors.deadletterqueue | dlq.posts | dlq.actors |
| NOTE tag_vocabulary is written directly by Flink Posts Op 5 via Milvus SDK — not via a Sink Connector. |
| --- |
| Parameter | Value | Rationale |
| --- | --- | --- |
| batch.size | 50 | Aligns with ~32 expected messages in 4s linger window at 8 posts/sec. Avoids over-allocated buffers. |
| linger.ms | 4000 (4s) | Throughput-optimised for Milvus IOPS. Product team accepts ~4s Milvus write lag. |
| errors.tolerance | all | Connector continues on bad messages. Failed records routed to DLQ with full error headers. |

## 8.4 Offset Commit Guarantee

• Sink Connectors commit Kafka offset only after a successful Milvus write.

• Milvus down → connector pauses, ingest.\* lag grows, Flink writes continue unaffected.

• Milvus recovers → connector resumes from last committed offset. Replays are safe (upsert idempotent; duplicate insert → DLQ).

• 3-day ingest.\* retention is the recovery window. Outage >3 days → manual replay from raw.\* (7-day retention).

# 9\. Milvus Collections

## 9.1 posts\_vecs

| Field | Type | Index | Purpose |
| --- | --- | --- | --- |
| post_id | VARCHAR(36) | PRIMARY KEY | UUIDv4 from Cassandra. |
| actor_id | VARCHAR(36) | Trie | Block-list NOT IN pre-filter. |
| content_vector | FLOAT_VECTOR(1024) | IVF_FLAT (COSINE) | Fused or text-only embedding. L2-normalised. |
| tags | VARCHAR(512) | — | Comma-separated scalar. Exact pre-filter. |
| is_deleted | BOOL | BITMAP | Mandatory filter: is_deleted == false on ALL ANN queries. |
| post_type | VARCHAR(64) | — | Pre-filter field. |
| visibility | VARCHAR(32) | — | Pre-filter field. |
| created_at | INT64 | STL_SORT | Recency window filter. |

## 9.2 tag\_vocabulary (Global Tag Store)

Stores one embedding per unique tag word globally. Written directly by Flink Posts Op 5. Immortal — post lifecycle has no effect.

| Field | Type | Index | Purpose |
| --- | --- | --- | --- |
| tag_name | VARCHAR(64) | PRIMARY KEY | Tag string (e.g. 'python'). Globally unique. Deduplication key. |
| vector_id | VARCHAR(36) | Trie | UUIDv4 at first embed time. Reference and tracing. |
| tag_vector | FLOAT_VECTOR(1024) | IVF_FLAT (COSINE) | Embedding of the tag word. L2-normalised. Embedded exactly once. |

## 9.3 actors\_vecs

| ▲ CHANGED Replaces users_vecs. Stores profile vectors for both USER and ENTITY actors. The actor_type field is not stored in Milvus — actor_id (actors.uuid) is sufficient as the universal identity for ANN queries. |
| --- |
| Field | Type | Index | Purpose |
| --- | --- | --- | --- |
| actor_id | VARCHAR(36) | PRIMARY KEY | UUIDv4. Universal actor identity — same as actor_id in posts_vecs. Covers both USER and ENTITY actors. |
| profile_vector | FLOAT_VECTOR(1024) | IVF_FLAT (COSINE) | Aggregated profile embedding. L2-normalised. |
| is_deleted | BOOL | BITMAP | Mandatory filter on all ANN queries. |

## 9.4 Python DDL & Index Config

| from pymilvus import CollectionSchema, FieldSchema, DataType# posts_vecs — unchangedFieldSchema("post_id", "VARCHAR", max_length=36, is_primary=True),FieldSchema("actor_id", "VARCHAR", max_length=36),FieldSchema("content_vector", "FLOAT_VECTOR", dim=1024),FieldSchema("tags", "VARCHAR", max_length=512),FieldSchema("is_deleted", "BOOL"),FieldSchema("post_type", "VARCHAR", max_length=64),FieldSchema("visibility", "VARCHAR", max_length=32),FieldSchema("created_at", "INT64")# tag_vocabulary — unchangedFieldSchema("tag_name", "VARCHAR", max_length=64, is_primary=True),FieldSchema("vector_id", "VARCHAR", max_length=36),FieldSchema("tag_vector", "FLOAT_VECTOR", dim=1024)# actors_vecs [CHANGED — replaces users_vecs]FieldSchema("actor_id", "VARCHAR", max_length=36, is_primary=True),FieldSchema("profile_vector", "FLOAT_VECTOR", dim=1024),FieldSchema("is_deleted", "BOOL")# Vector index (all collections)vector_index = {"index_type": "IVF_FLAT","metric_type": "COSINE","params": {"nlist": 128}}# nlist: 128 launch → 1024 at 1M entities → 4096 at 10M. Config-only change, no migration.# Scalar indexes# is_deleted → BITMAP (posts_vecs, actors_vecs)# actor_id → Trie (posts_vecs)# created_at → STL_SORT (posts_vecs) |
| --- |

# 10\. Image Embedding

Unchanged from v2.0.

## 10.1 Overview

Posts in Cassandra carry media\_ids (list<uuid>). Each references a media\_by\_id row with gcs\_url and media\_type. The Qwen3-VL model produces a single fused vector from text + image(s) together. This fused vector is stored as content\_vector in posts\_vecs.

## 10.2 Post Service API — Image URL Resolution

| Step | Component | Action |
| --- | --- | --- |
| 1 | Post Service | Write post to Cassandra. Retrieve media_ids[] from the written row. |
| 2 | Post Service | For each media_id: query media_by_id table. Retrieve gcs_url and media_type. |
| 3 | Post Service | Filter: retain only entries where media_type starts with 'image/'. Discard video/audio. |
| 4 | Post Service | Populate image_urls[] in the PostEvent with validated GCS URLs. Empty array if no images. |
| 5 | Post Service | Publish PostEvent (including image_urls[]) to raw.posts. |
| 6 | Flink Posts | Reads image_urls[] directly from PostEvent. Passes to /embed_multimodal if non-empty. No Cassandra interaction. |
| NOTE GCS bucket must be accessible from the Embedding Worker pod service account. Worker fetches image bytes from GCS directly. |
| --- |

# 11\. Tags Embedding Strategy

Unchanged from v2.0. Global tag\_vocabulary implemented.

| Property | Detail |
| --- | --- |
| Collection | tag_vocabulary: tag_name (PK VARCHAR64), vector_id (VARCHAR36), tag_vector[1024]. |
| Embedding | Flink Posts Op 5: scalar search by tag_name before each embed. Found → skip. Not found → /embed → generate vector_id → insert into Milvus. |
| Deduplication | tag_name PK: each tag word stored exactly once. vector_id assigned at first insert for tracing. |
| Semantic behaviour | Each tag has its own independent vector. ANN on tag_vector finds semantically similar tags. |
| Post lifecycle | Tags are immortal. Soft-deleting or updating a post has zero effect on tag_vocabulary. |
| ingest.posts | No tags_vector field. Only tags scalar (comma-separated) carried. |
| Storage | One row per unique tag globally. |

# 12\. Operation Routing — INSERT vs UPSERT

| Layer | INSERT path | UPSERT path |
| --- | --- | --- |
| raw.* (service) | operation = INSERT | operation = UPDATE |
| Flink | Passes through | Maps UPDATE → UPSERT |
| ingest.* (to Milvus) | operation = INSERT | operation = UPSERT |
| Milvus Sink | Calls insert() | Calls upsert() |
| Milvus result | New row created | Existing row replaced by PK. Idempotent. |
| ⚠ CRITICAL Milvus insert() throws DuplicatePrimaryKeyError if the PK already exists. Flink idempotency dedup is the primary guard. If an INSERT bypasses dedup (e.g. after 7-day state TTL expiry), the Milvus write fails → DLQ. DLQ operators should replay such messages as UPSERT if the entity already exists in Milvus. |
| --- |

## 12.1 Posts Routing

| Event | raw.posts op | ingest.posts op | Milvus Action |
| --- | --- | --- | --- |
| New post | INSERT | INSERT + content_vector, tags scalar | insert() on posts_vecs. Flink Op 5 handles new tags into tag_vocabulary. |
| Content / fields updated | UPDATE | UPSERT + new content_vector, tags scalar | upsert() on posts_vecs. tag_vocabulary updated for new tags. |
| is_deleted = true | UPDATE | UPSERT + new content_vector + tags scalar, is_deleted=true | upsert() — vector and flag both updated |

## 12.2 Actors Routing

| ▲ CHANGED Replaces Users Routing. Applies to both USER and ENTITY actor_type events. |
| --- |
| Event | actor_type | raw.actors op | ingest.actors op | Milvus Action |
| --- | --- | --- | --- | --- |
| New user | USER | INSERT | INSERT + profile_vector | insert() into actors_vecs (keyed by actor_id) |
| New entity | ENTITY | INSERT | INSERT + profile_vector | insert() into actors_vecs (keyed by actor_id) |
| Any profile update | USER | UPDATE | UPSERT + new profile_vector | upsert() by actor_id |
| Any profile update | ENTITY | UPDATE | UPSERT + new profile_vector | upsert() by actor_id |
| is_deleted = true | USER | UPDATE | UPSERT + profile_vector, is_deleted=true | upsert() — flag flipped |
| is_deleted = true | ENTITY | UPDATE | UPSERT + profile_vector, is_deleted=true | upsert() — flag flipped |

# 13\. Soft-Delete Strategy

| Entity | Flink Behaviour | Vector Re-embedded? | Milvus Action |
| --- | --- | --- | --- |
| Post (is_deleted=true) | Reads UPDATE from raw.posts. Straight-through: Embedding Worker → fresh content_vector. Op 5 checks/inserts new tags. Emits UPSERT with content_vector + is_deleted=true to ingest.posts. | YES — same path as any update | upsert() on posts_vecs. tag_vocabulary unaffected. |
| USER actor (is_deleted=true) | Reads UPDATE from raw.actors. Op 4A: fetches all 4 MongoDB collections. Op 5A: re-builds embed_text from live data. Emits UPSERT { actor_id, profile_vector, is_deleted=true }. | YES — profile is re-embedded | upsert() on actors_vecs — vector and flag updated. |
| ENTITY actor (is_deleted=true) | Reads UPDATE from raw.actors. Op 4B: fetches Postgres actors row. Op 5B: re-builds embed_text from live actors columns. Emits UPSERT { actor_id, profile_vector, is_deleted=true }. | YES — profile is re-embedded | upsert() on actors_vecs — vector and flag updated. |
| ⚠ CRITICAL All ANN queries from the Feed Algorithm MUST include is_deleted == false as a scalar pre-filter. Soft-deleted entities remain physically in Milvus and appear in results if this filter is omitted. |
| --- |

# 14\. End-to-End Data Flows

## 14.1 Post Create (with Image)

| # | Component | Action |
| --- | --- | --- |
| 1 | Post Service | Write to Cassandra. Resolve media_ids → image_urls[]. Publish PostEvent (INSERT, image_urls=[], actor_id) to raw.posts. Return 201. |
| 2 | Flink Posts Op4 | Dedup passes. Reads image_urls[] from PostEvent. /embed_multimodal → fused content_vector[1024]. |
| 3 | Flink Posts Op5 | Each tag: scalar search tag_vocabulary by tag_name. New tags → /embed → insert { tag_name, vector_id, tag_vector }. |
| 4 | Flink Posts Op6 | Publish INSERT (content_vector, tags scalar, actor_id) to ingest.posts. |
| 5 | Sink (posts_vecs) | Batch (50 / 4s). Milvus insert() on posts_vecs. |
| 6 | Feed Algorithm | ANN on posts_vecs (is_deleted==false). Tag similarity via tag_vocabulary. |

## 14.2 User Profile Update

| # | Component | Action |
| --- | --- | --- |
| 1 | User Service | Write to MongoDB. Lookup actor_id from Postgres: SELECT uuid FROM actors WHERE user_id = $mongo_id AND type = 'USER'. Publish ActorEvent (actor_type=USER, actor_id, user_id, UPDATE, collection_name=experience) to raw.actors. Return 200. |
| 2 | Flink Actors Op4A | Dedup passes (keyed by actor_id). actor_type=USER → fetch all 4 MongoDB collections using user_id. Build embed_text from heading · about · location · education · experience · projects. |
| 3 | Flink Actors Op7-8 | /embed → profile_vector[1024]. Drop user_id. Publish UPSERT { actor_id, profile_vector, is_deleted=false } keyed by actor_id to ingest.actors. |
| 4 | Sink (actors_vecs) | Batch. Milvus upsert() — row replaced with new vector. |

## 14.3 Entity Profile Update

| ★ NEW New flow introduced in v3.0. Entity Service publishes to raw.actors with actor_type=ENTITY. No MongoDB fetch occurs. |
| --- |
| # | Component | Action |
| --- | --- | --- |
| 1 | Entity Service | Write to Postgres entities table. Lookup actor_id from Postgres: SELECT uuid FROM actors WHERE entity_id = $entity_uuid AND type = 'ENTITY'. Publish ActorEvent (actor_type=ENTITY, actor_id, user_id=null, UPDATE) to raw.actors. Return 200. |
| 2 | Flink Actors Op4B | Dedup passes (keyed by actor_id). actor_type=ENTITY → fetch Postgres actors row: SELECT display_name, about, heading, location FROM actors WHERE uuid = $actor_id AND type = 'ENTITY'. |
| 3 | Flink Actors Op5B | Build embed_text: '[display_name]. [heading]. [about]. Location: [location].' NULL fields skipped. |
| 4 | Flink Actors Op7-8 | /embed → profile_vector[1024]. Drop user_id (null anyway). Publish UPSERT { actor_id, profile_vector, is_deleted=false } keyed by actor_id to ingest.actors. |
| 5 | Sink (actors_vecs) | Batch. Milvus upsert() — row replaced with new vector. |

## 14.4 Latency Budget

| Stage | Typical | Notes |
| --- | --- | --- |
| Service API → raw.* publish | ~20ms | acks=all, single broker. Includes actor_id Postgres lookup at API layer (~2ms on indexed read). |
| Flink: dedup | ~30ms | Keyed state lookup only. |
| Embedding Worker — content/fused | ~300ms | Qwen3-VL 2B. GPU strongly recommended. |
| Flink Op5: tag_vocabulary check + embed | ~50ms avg | Scalar search per tag. Near-zero for warm vocabulary. |
| Flink Op4A: MongoDB fetch (USER) | ~80ms | 4 concurrent collection fetches. |
| Flink Op4B: Postgres fetch (ENTITY) | ~5ms | Single indexed row read. Significantly faster than MongoDB fetch path. |
| Flink → ingest.* publish | ~50ms | Local broker. |
| Milvus Sink: linger + batch write | ~4000ms | linger.ms=4000. Throughput-optimised. |
| Total (post with image) | ~4700ms | Milvus sink dominates. |
| Total (USER actor update) | ~4480ms | MongoDB fetch + single embed call. |
| Total (ENTITY actor update) | ~4405ms | Postgres fetch (~5ms) + single embed call. Faster than USER path. |
| NOTE Pipeline processing (Flink through embedding) completes in ~750ms for posts, ~420ms for USER actors, ~345ms for ENTITY actors. The ~4s lag is entirely at the Milvus write stage due to linger.ms=4000. This is an accepted product tradeoff for Milvus IOPS efficiency. |
| --- |

# 15\. Error Handling & Dead Letter Queues

## 15.1 Error Matrix

| Error | Cause | Class | Action | DLQ? |
| --- | --- | --- | --- | --- |
| Avro parse / validation | Malformed message | Non-transient | Emit to DLQ. Skip. Continue. | Yes |
| Duplicate idempotency key | Client retry / at-least-once | Expected | Silently discard. No DLQ. | No |
| actor_id Postgres lookup fail | Postgres unreachable / actor not found | Transient (DB) / Non-transient (not found) | Service returns 503. Message NOT published. Client retries. If actor row genuinely missing → alert, fix data, retry. | No (never enters Kafka) |
| GCS image fetch fail (worker) | GCS unreachable or image deleted | Transient | Worker returns 503. Flink backoff 1s→2s→4s. DLQ after 3rd. | Yes — dlq.posts |
| Embedding 429/503/504/timeout | Worker rate-limit / overload | Transient | Backoff 1s→2s→4s. DLQ after 3rd. | Yes |
| Embedding 400/422 | Bad input / context overflow | Non-transient | DLQ immediately. No retry. | Yes |
| MongoDB fetch fail (USER actors) | Collection unavailable | Transient | Backoff 1s→2s→4s. DLQ after 3rd → dlq.actors. | Yes — dlq.actors |
| Postgres fetch fail (ENTITY) | Postgres unavailable | Transient | Backoff 1s→2s→4s. DLQ after 3rd → dlq.actors. | Yes — dlq.actors |
| Kafka publish fail (ingest.*) | Broker unavailable | Transient | Backoff. raw.* offset NOT advanced. DLQ after 3rd. | Yes |
| tag_vocabulary search/insert fail | Milvus unavailable during Flink Op 5 | Transient | Log warning, skip tag. Post event not failed. | No |
| Milvus insert() DuplicatePK | INSERT on existing PK (dedup TTL expired) | Expected/DLQ | Sink → DLQ. Replay as UPSERT. | Yes |
| Milvus write fail (general) | Milvus down | Transient | Sink retries. ingest.* lag grows. Flink unaffected. | No |
| Flink job crash | Unhandled exception | Recoverable | Restore from RocksDB checkpoint. Resume offset. | No |
| API publish fail / client no retry | Kafka down / client abandons | Accepted risk | Entity in DB, absent from Milvus. Reconciliation job recommended. | No |

## 15.2 DLQ Message Envelope

| {"dlq_reason": "EmbeddingTimeout","dlq_timestamp": 1718200000000,"retry_count": 3,"flink_operator": "AsyncIO-EmbeddingWorkerCall","flink_job": "flink-actors-embedding","original_payload": { ... original raw.actors or raw.posts message ... }} |
| --- |

## 15.3 DLQ Recovery Runbook

• Inspect dlq\_reason and flink\_operator to identify root cause.

• Transient errors: replay DLQ message to appropriate raw.\* topic after root cause resolved.

• DuplicatePrimaryKeyError on INSERT: entity exists in Milvus. Replay as UPSERT or discard if state is correct.

• HTTP 422 (context overflow): fix source data before replaying.

• GCS failure: verify GCS URL in the original\_payload is valid and Embedding Worker pod has GCS read IAM access.

• \[NEW\] Postgres fetch failure (ENTITY): verify actors row exists for entity\_id and Postgres is reachable from Flink pod.

• High DLQ volume: verify Embedding Worker health, Milvus availability, Postgres connectivity, and Kafka broker status before bulk replay.

# 16\. Scaling & Resource Budgets

| Component | Min Pods | Scale Trigger | CPU / RAM per Pod |
| --- | --- | --- | --- |
| Flink Job Manager (Posts) | 1 | N/A — singleton | 0.5 CPU / 512Mi |
| Flink Task Manager (Posts) | 2 | raw.posts consumer lag > 10k msgs | 2 CPU / 4Gi |
| Flink Job Manager (Actors) | 1 | N/A — singleton | 0.5 CPU / 512Mi |
| Flink Task Manager (Actors) | 2 | raw.actors consumer lag > 5k msgs | 2 CPU / 4Gi |
| Embedding Worker | 2 | HTTP request queue depth > 200 | 4 CPU / 8Gi (GPU strongly preferred) |
| ⚠ CRITICAL GPU nodes are strongly recommended for the Embedding Worker. Qwen3-VL-2B without GPU will breach the Flink processing budget under moderate load and cause cascading backpressure on the pipeline. |
| --- |

# 17\. Shared Utility Library

| Function | Signature | Consumers | Notes |
| --- | --- | --- | --- |
| normalise_vector | (v: float[1024]) → float[1024] | Feed Algorithm (query vectors) | L2-normalise to unit vector. Required before any Milvus ANN query call. |
| def normalise_vector(v: list[float]) -> list[float]:import numpy as nparr = np.array(v, dtype=np.float32)magnitude = np.linalg.norm(arr)if magnitude == 0:raise ValueError("Zero vector cannot be normalised")return (arr / magnitude).tolist() |
| --- |

# 18\. Non-Functional Requirements

| Property | Target | How Met |
| --- | --- | --- |
| Pipeline processing latency | < 1s (Flink through embedding) | AsyncIO prevents blocking. Posts ~750ms, USER actors ~420ms, ENTITY actors ~345ms. Milvus sink lag (~4s) is a separate accepted tradeoff. |
| Milvus update latency | ~4-5s (accepted by product team) | linger.ms=4000, batch.size=50. Optimised for Milvus IOPS at 8 posts/sec launch volume. |
| Per-entity ordering | Strict INSERT→UPDATE→soft-delete per entity | actor_id (UUIDv4) is Kafka partition key on raw.actors and ingest.actors. All ops for same actor arrive at Flink in order. |
| Throughput | >500 posts/min, >200 actor updates/min | 1 task manager at launch. HPA on Kafka consumer lag. AsyncIO: 100 concurrent embed calls per thread. |
| Durability — zero message loss | No loss under any single-component failure | raw.* 7-day, ingest.* 3-day retention. Flink checkpoint 10s. raw.* offset committed only after ingest.* publish. Milvus sink offset committed only after write. |
| Idempotency | Exactly-once effect in Milvus | Flink MapState keyed by actor_id, TTL=7 days. Milvus upsert() idempotent. |
| Scalability | 10M posts, 1M actors — no redesign | Kafka partitions, Flink TMs, KFP pods, Sink tasks all scale independently. nlist tunable without schema migration. |
| Availability | No single point of failure | All components auto-restart. Flink restores from checkpoint. Sink restarts from last committed offset. KFP readiness probes. |
| Search correctness | Soft-deleted entities never in ANN results | BITMAP index on is_deleted. Mandatory is_deleted==false pre-filter on all ANN queries across posts_vecs and actors_vecs. |