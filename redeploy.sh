#!/bin/bash
set -e

# ============================================================
# 🚀 Flink Embedding Pipeline - Full Redeploy Script
# ============================================================
# Usage: ./redeploy.sh [posts|actors|both]
# Default: both (deploys posts_job.py AND actors_job.py)
# ============================================================

YELLOW='\033[1;33m'
GREEN='\033[1;32m'
RED='\033[1;31m'
CYAN='\033[1;36m'
NC='\033[0m' # No Color

JOB_TYPE="${1:-both}"
PROJECT_DIR="$(cd "$(dirname "$0")" && pwd)"

echo -e "${CYAN}============================================${NC}"
echo -e "${CYAN}   Flink Embedding Pipeline - Redeploy      ${NC}"
echo -e "${CYAN}============================================${NC}"

# ─── Phase 1: Cleanup ──────────────────────────────────────
echo -e "\n${YELLOW}📦 Phase 1: Stopping old containers & cleanup...${NC}"
cd "$PROJECT_DIR"
docker-compose down --remove-orphans 2>/dev/null || true
rm -f utils.zip
echo -e "${GREEN}✅ Cleanup done.${NC}"

# ─── Phase 2: Build & Start Infrastructure ──────────────────
echo -e "\n${YELLOW}🏗️  Phase 2: Building custom Flink+Python image & starting containers...${NC}"
docker-compose build --no-cache flink-jobmanager
docker-compose up -d
echo -e "${GREEN}✅ Containers started.${NC}"

# ─── Phase 3: Wait for services to be ready ─────────────────
echo -e "\n${YELLOW}⏳ Phase 3: Waiting for services to be healthy...${NC}"

# Wait for Kafka
echo -n "  Waiting for Kafka..."
for i in $(seq 1 30); do
    if docker-compose exec -T kafka kafka-topics --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
        echo -e " ${GREEN}Ready!${NC}"
        break
    fi
    if [ $i -eq 30 ]; then
        echo -e " ${RED}TIMEOUT! Kafka not ready after 60s${NC}"
        exit 1
    fi
    sleep 2
    echo -n "."
done

# Wait for Flink JobManager
echo -n "  Waiting for Flink JobManager..."
for i in $(seq 1 30); do
    if curl -s http://localhost:8081/overview >/dev/null 2>&1; then
        echo -e " ${GREEN}Ready!${NC}"
        break
    fi
    if [ $i -eq 30 ]; then
        echo -e " ${RED}TIMEOUT! Flink JobManager not ready after 60s${NC}"
        exit 1
    fi
    sleep 2
    echo -n "."
done

# Wait for TaskManager to register
echo -n "  Waiting for TaskManager registration..."
for i in $(seq 1 30); do
    TM_COUNT=$(curl -s http://localhost:8081/taskmanagers 2>/dev/null | python3 -c "import sys,json; print(len(json.loads(sys.stdin.read()).get('taskmanagers',[])))" 2>/dev/null || echo "0")
    if [ "$TM_COUNT" -ge 1 ]; then
        echo -e " ${GREEN}Ready! ($TM_COUNT TaskManager(s))${NC}"
        break
    fi
    if [ $i -eq 30 ]; then
        echo -e " ${RED}TIMEOUT! No TaskManagers registered after 60s${NC}"
        exit 1
    fi
    sleep 2
    echo -n "."
done

# Verify Python is working inside Flink containers
echo -n "  Verifying Python inside Flink..."
JM_CONTAINER="$(docker-compose ps -q flink-jobmanager)"
PY_VERSION=$(docker exec "$JM_CONTAINER" python3 --version 2>&1 || echo "NOT FOUND")
if [[ "$PY_VERSION" == *"Python"* ]]; then
    echo -e " ${GREEN}$PY_VERSION${NC}"
else
    echo -e " ${RED}Python not found in Flink container! Build may have failed.${NC}"
    exit 1
fi

# ─── Phase 4: Prepare dependencies ──────────────────────────
echo -e "\n${YELLOW}📋 Phase 4: Preparing dependencies...${NC}"

# Create utils.zip for -pyfs distribution
cd "$PROJECT_DIR"
zip -r utils.zip utils/ -x "utils/__pycache__/*"
echo -e "  Created utils.zip"

# Copy Kafka connector JAR into JobManager lib
docker cp flink-sql-connector-kafka-1.17.0.jar \
    "$JM_CONTAINER":/opt/flink/lib/ 2>/dev/null && \
    echo -e "  Copied Kafka connector JAR to JobManager" || \
    echo -e "  ${YELLOW}⚠️  Kafka JAR copy failed (check if file exists locally)${NC}"

# Copy utils.zip into JobManager (for -pyfs)
docker cp utils.zip "$JM_CONTAINER":/opt/flink/
echo -e "  Copied utils.zip into JobManager"

echo -e "${GREEN}✅ Dependencies ready.${NC}"

# ─── Phase 5: Create Kafka topics ───────────────────────────
echo -e "\n${YELLOW}📡 Phase 5: Creating Kafka topics...${NC}"
docker-compose exec -T kafka bash -c "
    kafka-topics --bootstrap-server localhost:9092 --create --topic raw.posts --partitions 1 --replication-factor 1 --if-not-exists 2>&1
    kafka-topics --bootstrap-server localhost:9092 --create --topic raw.actors --partitions 1 --replication-factor 1 --if-not-exists 2>&1
    kafka-topics --bootstrap-server localhost:9092 --create --topic ingest.posts --partitions 1 --replication-factor 1 --if-not-exists 2>&1
    kafka-topics --bootstrap-server localhost:9092 --create --topic ingest.actors --partitions 1 --replication-factor 1 --if-not-exists 2>&1
    kafka-topics --bootstrap-server localhost:9092 --create --topic dlq.posts --partitions 1 --replication-factor 1 --if-not-exists 2>&1
    kafka-topics --bootstrap-server localhost:9092 --create --topic dlq.actors --partitions 1 --replication-factor 1 --if-not-exists 2>&1
" 2>/dev/null
echo -e "${GREEN}✅ Kafka topics created.${NC}"

# ─── Phase 6: Submit Flink Job(s) ───────────────────────────
echo -e "\n${YELLOW}🚀 Phase 6: Submitting Flink job(s)...${NC}"

FLINK_SUBMIT_CMD="flink run -d"
COMMON_ARGS="-pyfs /opt/flink/utils.zip -j /opt/flink/lib/flink-sql-connector-kafka-1.17.0.jar"

submit_job() {
    local job_file=$1
    local job_name=$2
    echo -e "  Submitting ${CYAN}${job_name}${NC}..."
    
    OUTPUT=$(docker exec \
        -e PYFLINK_CLIENT_EXECUTABLE=/usr/bin/python3 \
        -e PYFLINK_INTERPRETER_PYTHON=/usr/bin/python3 \
        "$JM_CONTAINER" \
        $FLINK_SUBMIT_CMD -py /opt/flink/flink-jobs/${job_file} $COMMON_ARGS \
        2>&1)
    
    EXIT_CODE=$?
    echo "$OUTPUT" | tail -10
    
    if [ $EXIT_CODE -eq 0 ] && echo "$OUTPUT" | grep -q "Job has been submitted with JobID"; then
        JOB_ID=$(echo "$OUTPUT" | grep "JobID" | grep -oP '[a-f0-9]{32}')
        echo -e "  ${GREEN}✅ ${job_name} submitted! JobID: ${JOB_ID}${NC}"
    else
        echo -e "  ${RED}❌ ${job_name} submission FAILED (exit code: $EXIT_CODE)${NC}"
        echo -e "  ${RED}Full output:${NC}"
        echo "$OUTPUT"
        return 1
    fi
}

case "$JOB_TYPE" in
    posts)
        submit_job "posts_job.py" "Post Embedding Pipeline"
        ;;
    actors)
        submit_job "actors_job.py" "Actor Embedding Pipeline"
        ;;
    both)
        submit_job "posts_job.py" "Post Embedding Pipeline"
        echo ""
        submit_job "actors_job.py" "Actor Embedding Pipeline"
        ;;
    *)
        echo -e "${RED}Unknown job type: $JOB_TYPE. Use: posts, actors, or both${NC}"
        exit 1
        ;;
esac

# ─── Phase 7: Status Report ─────────────────────────────────
echo -e "\n${CYAN}============================================${NC}"
echo -e "${CYAN}   📊 Status Report                          ${NC}"
echo -e "${CYAN}============================================${NC}"

# Show running jobs
echo -e "\n  ${YELLOW}Running Jobs:${NC}"
curl -s http://localhost:8081/jobs/overview 2>/dev/null | python3 -c "
import sys, json
try:
    data = json.loads(sys.stdin.read())
    for job in data.get('jobs', []):
        state = job.get('state', 'UNKNOWN')
        name = job.get('name', 'N/A')
        jid = job.get('jid', 'N/A')
        color = '\033[1;32m' if state == 'RUNNING' else '\033[1;31m'
        print(f'    {color}{state}\033[0m  {name}  (ID: {jid[:8]}...)')
except:
    print('    Could not fetch job status')
" 2>/dev/null

echo ""
echo -e "  Flink Dashboard:   ${GREEN}http://localhost:8081${NC}"
echo -e "  Embedding Worker:  ${GREEN}http://localhost:8000/health${NC}"
echo ""
echo -e "  ${YELLOW}Next steps:${NC}"
echo -e "  1. Check logs:  ${CYAN}docker-compose logs -f flink-taskmanager${NC}"
echo -e "  2. Send data:   ${CYAN}PYTHONPATH=. python3 data-generator/send_kafka_triggers.py${NC}"
echo -e "  3. Flink UI:    ${CYAN}http://localhost:8081/#/job/running${NC}"
echo ""
echo -e "${GREEN}🎉 Deployment complete!${NC}"
