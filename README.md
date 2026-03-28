# Flink Embedding Pipeline v3.0

This repository contains a full Apache Flink-based multimodal embedding pipeline. It consumes raw events from Kafka (originated from Cassandra, Postgres, and MongoDB), deduplicates them, fetches required multimodal context, calls an embedding model to generate L2-normalised vectors, and sinks the processed rows into Milvus via Kafka for ANN search algorithms.

## Quick Start
To test the entire pipeline end-to-end (including container builds, database seeding, Kafka event triggering, and background log capturing), run the following two commands:

### 1. Build and Deploy the Cluster
This script cleans up old containers, builds the custom Flink Python image, spins up all infrastructure (Kafka, Postgres, Mongo, Cassandra, Zookeeper, Flink, and the Embedding worker), packages Python utility libraries, and submits the Flink PyFlink jobs to the JobManager.
```bash
chmod +x redeploy.sh
./redeploy.sh
```
*Note: The first time you run this, it will take several minutes to build the custom `flink-python` Docker image.*

### 2. Run the End-to-End Test
Once the cluster is up and Flink jobs are running, execute the full test. 
```bash
chmod +x run_full_test.sh
./run_full_test.sh
```
This script acts as the master orchestrator. It will:
1. **Seed Databases:** Populate Postgres with 1,500 actors, MongoDB with 1,000 user profiles, and Cassandra with 2,000 multimodal posts.
2. **Start Log Trackers:** Spin up background processes to track `flink-taskmanager`, `flink-jobmanager`, and `embedding-worker` logs.
3. **Trigger Kafka Events:** Send all 3,500 generated records to `raw.posts` and `raw.actors` Kafka topics.
4. **Wait for Processing:** Wait exactly 60 seconds for Flink to process the streams.
5. **Collect Result Statistics:** Collate Flink job statuses, Kafka sink offsets, and embedding API requests into clean summaries inside the `logs/` folder.

---

## Verifying the Run
After running the full test, check the generated `logs/` directory. The master script will tell you exactly which files to read at the end of the run.

You can manually inspect the logs by running:
```bash
# Verify the records were produced to Kafka
cat logs/kafka_triggers_*.log

# Check the Flink TaskManager logic and processing
cat logs/taskmanager_*.log

# Verify the embedding worker processed requests
cat logs/embedding_worker_*.log

# Verify final throughput and offsets
cat logs/final_status_*.log
```

You can also visit the **Flink UI** at any time during the process to watch the data streaming live:
👉 **[http://localhost:8081](http://localhost:8081)**

---

## Architecture Context (LLD v3.0)
- **Posts Pipeline:** Reads `raw.posts` → Fused text+image embedding via API → Appends Tags → Sinks exactly-once payload to `ingest.posts`.
- **Actors Pipeline:** Branches by `actor_type`. For `ENTITY`, it fetches context from Postgres. For `USER`, it leverages Python MongoDB drivers inside PyFlink to merge `users`, `education`, `experience`, and `projects` collections → Generates unified vector → Sinks to `ingest.actors`.
- **Idempotency:** Transient issues, duplicate deliveries, and service retries are silently dropped by a 7-day RocksDB `MapState` keyed check using a `SHA-256` signature.
- **Simulated Embeddings:** By default, the `embedding-worker` simulates a deterministic 1024-dimensional normalized array in Python rather than downloading the Qwen3-VL 2B ML model weights for much faster testing and hardware flexibility.
