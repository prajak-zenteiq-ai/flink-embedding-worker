#!/bin/bash
set -e

# ============================================================
# 🧪 Full Pipeline Test — Seed DBs → Kafka → Flink → Embed → Logs
# ============================================================
# Usage: ./run_full_test.sh
# Output: logs/ directory with all pipeline logs
# ============================================================

YELLOW='\033[1;33m'
GREEN='\033[1;32m'
RED='\033[1;31m'
CYAN='\033[1;36m'
NC='\033[0m'

PROJECT_DIR="$(cd "$(dirname "$0")" && pwd)"
LOG_DIR="$PROJECT_DIR/logs"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)

cd "$PROJECT_DIR"
source venv/bin/activate 2>/dev/null || true

echo -e "${CYAN}============================================${NC}"
echo -e "${CYAN}   Full Pipeline Test — $TIMESTAMP          ${NC}"
echo -e "${CYAN}============================================${NC}"

# Create logs directory
mkdir -p "$LOG_DIR"

# ─── Phase 1: Verify Infrastructure ────────────────────────
echo -e "\n${YELLOW}🔍 Phase 1: Verifying infrastructure...${NC}"

check_service() {
    local name=$1
    local cmd=$2
    if eval "$cmd" >/dev/null 2>&1; then
        echo -e "  ✅ $name"
        return 0
    else
        echo -e "  ❌ $name — NOT AVAILABLE"
        return 1
    fi
}

check_service "Docker"        "docker ps"
check_service "Kafka"         "docker-compose exec -T kafka kafka-topics --bootstrap-server localhost:9092 --list"
check_service "Flink"         "curl -s http://localhost:8081/overview"
check_service "PostgreSQL"    "docker-compose exec -T postgres pg_isready -U admin"
check_service "MongoDB"       "docker-compose exec -T mongodb mongosh --quiet --eval 'db.runCommand({ping:1})' --authenticationDatabase admin -u admin -p password"
check_service "Cassandra"     "docker-compose exec -T cassandra cqlsh -e 'DESCRIBE KEYSPACES'"
check_service "EmbedWorker"   "curl -s http://localhost:8000/health"

# Show Flink jobs
echo -e "\n  ${CYAN}Flink Jobs:${NC}"
curl -s http://localhost:8081/jobs/overview 2>/dev/null | python3 -c "
import sys, json
try:
    data = json.loads(sys.stdin.read())
    for job in data.get('jobs', []):
        state = job.get('state', '?')
        name = job.get('name', 'N/A')
        icon = '🟢' if state == 'RUNNING' else '🔴'
        print(f'    {icon} {state:10s} {name}')
except:
    print('    ⚠️  Could not fetch jobs')
" 2>/dev/null

# ─── Phase 2: Seed Databases ───────────────────────────────
echo -e "\n${YELLOW}🌱 Phase 2: Seeding databases with thousands of records...${NC}"

echo -e "\n  ${CYAN}[2a] Seeding PostgreSQL (1500 actors)...${NC}"
PYTHONPATH=. python3 data-generator/generate_postgres.py 2>&1 | tee "$LOG_DIR/seed_postgres_${TIMESTAMP}.log"

echo -e "\n  ${CYAN}[2b] Seeding MongoDB (1000 user profiles)...${NC}"
PYTHONPATH=. python3 data-generator/generate_mongo.py 2>&1 | tee "$LOG_DIR/seed_mongo_${TIMESTAMP}.log"

echo -e "\n  ${CYAN}[2c] Seeding Cassandra (2000 posts + media)...${NC}"
PYTHONPATH=. python3 data-generator/generate_cassandra.py 2>&1 | tee "$LOG_DIR/seed_cassandra_${TIMESTAMP}.log"

echo -e "\n${GREEN}✅ All databases seeded!${NC}"

# Verify counts
echo -e "\n${YELLOW}📊 Database Counts:${NC}"
echo -n "  Postgres actors: "
docker-compose exec -T postgres psql -U admin -d actor_db -t -c "SELECT COUNT(*) FROM actors;" 2>/dev/null | tr -d ' '
echo -n "  Postgres USERs:  "
docker-compose exec -T postgres psql -U admin -d actor_db -t -c "SELECT COUNT(*) FROM actors WHERE type='USER';" 2>/dev/null | tr -d ' '
echo -n "  Postgres ENTITYs:"
docker-compose exec -T postgres psql -U admin -d actor_db -t -c "SELECT COUNT(*) FROM actors WHERE type='ENTITY';" 2>/dev/null | tr -d ' '
echo -n "  MongoDB users:   "
docker-compose exec -T mongodb mongosh --quiet user_db --authenticationDatabase admin --eval "db.users.countDocuments({})" -u admin -p password 2>/dev/null
echo -n "  Cassandra posts: "
docker-compose exec -T cassandra cqlsh -e "SELECT COUNT(*) FROM post_ks.post_by_id;" 2>/dev/null | grep -oP '\d+' | head -1
echo -n "  Cassandra media: "
docker-compose exec -T cassandra cqlsh -e "SELECT COUNT(*) FROM post_ks.media_by_id;" 2>/dev/null | grep -oP '\d+' | head -1

# ─── Phase 3: Capture TaskManager Logs (background) ─────────
echo -e "\n${YELLOW}📜 Phase 3: Starting log capture...${NC}"

# Capture TaskManager logs in background
docker-compose logs -f flink-taskmanager > "$LOG_DIR/taskmanager_${TIMESTAMP}.log" 2>&1 &
TM_LOG_PID=$!
echo -e "  TaskManager log PID: $TM_LOG_PID → $LOG_DIR/taskmanager_${TIMESTAMP}.log"

# Capture JobManager logs in background
docker-compose logs -f flink-jobmanager > "$LOG_DIR/jobmanager_${TIMESTAMP}.log" 2>&1 &
JM_LOG_PID=$!
echo -e "  JobManager log PID:  $JM_LOG_PID → $LOG_DIR/jobmanager_${TIMESTAMP}.log"

# Capture embedding worker logs in background
docker-compose logs -f embedding-worker > "$LOG_DIR/embedding_worker_${TIMESTAMP}.log" 2>&1 &
EW_LOG_PID=$!
echo -e "  EmbedWorker log PID: $EW_LOG_PID → $LOG_DIR/embedding_worker_${TIMESTAMP}.log"

# ─── Phase 4: Send All Data to Kafka ────────────────────────
echo -e "\n${YELLOW}🚀 Phase 4: Sending ALL data to Kafka...${NC}"
PYTHONPATH=. python3 data-generator/send_kafka_triggers.py 2>&1 | tee "$LOG_DIR/kafka_triggers_${TIMESTAMP}.log"

# ─── Phase 5: Wait for Processing & Capture Output ──────────
echo -e "\n${YELLOW}⏳ Phase 5: Waiting 60s for Flink to process events...${NC}"
echo -e "  (Check real-time logs: ${CYAN}tail -f logs/taskmanager_${TIMESTAMP}.log${NC})"

for i in $(seq 1 12); do
    sleep 5
    ELAPSED=$((i * 5))
    # Check if jobs are still running
    RUNNING=$(curl -s http://localhost:8081/jobs/overview 2>/dev/null | python3 -c "
import sys, json
try:
    data = json.loads(sys.stdin.read())
    running = sum(1 for j in data.get('jobs', []) if j.get('state') == 'RUNNING')
    print(running)
except:
    print(0)
" 2>/dev/null)
    echo -e "  ⏱️  ${ELAPSED}s elapsed | ${RUNNING} jobs running"
done

# ─── Phase 6: Collect Final Results ─────────────────────────
echo -e "\n${YELLOW}📊 Phase 6: Collecting results...${NC}"

# Kill background log processes
kill $TM_LOG_PID $JM_LOG_PID $EW_LOG_PID 2>/dev/null || true

# Save Flink job status
echo -e "\n  ${CYAN}Flink Job Status:${NC}"
curl -s http://localhost:8081/jobs/overview 2>/dev/null | python3 -c "
import sys, json
try:
    data = json.loads(sys.stdin.read())
    for job in data.get('jobs', []):
        state = job.get('state', '?')
        name = job.get('name', 'N/A')
        jid = job.get('jid', 'N/A')
        icon = '🟢' if state == 'RUNNING' else '🔴'
        print(f'    {icon} {state:10s} {name} (ID: {jid[:12]}...)')
except:
    print('    ⚠️  Could not fetch')
" 2>/dev/null | tee -a "$LOG_DIR/final_status_${TIMESTAMP}.log"

# Check Kafka topic lag/offsets
echo -e "\n  ${CYAN}Kafka Topic Offsets:${NC}"
for topic in raw.posts raw.actors ingest.posts ingest.actors; do
    OFFSET=$(docker-compose exec -T kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic $topic --time -1 2>/dev/null | head -1 || echo "N/A")
    echo "    $topic → $OFFSET"
done 2>/dev/null | tee -a "$LOG_DIR/final_status_${TIMESTAMP}.log"

# TaskManager Processing Stats  
echo -e "\n  ${CYAN}TaskManager Processing Summary:${NC}"
TM_LOG="$LOG_DIR/taskmanager_${TIMESTAMP}.log"
if [ -f "$TM_LOG" ]; then
    TOTAL_LINES=$(wc -l < "$TM_LOG")
    ERROR_LINES=$(grep -ci "error\|exception\|fail" "$TM_LOG" 2>/dev/null || echo "0")
    WARN_LINES=$(grep -ci "warn" "$TM_LOG" 2>/dev/null || echo "0")
    echo "    Total log lines:  $TOTAL_LINES"
    echo "    Errors:           $ERROR_LINES"
    echo "    Warnings:         $WARN_LINES"
    
    # Show last 20 lines of TaskManager output
    echo -e "\n  ${CYAN}Last 20 TaskManager lines:${NC}"
    tail -20 "$TM_LOG" | sed 's/^/    /'
fi

# Embedding Worker Stats
echo -e "\n  ${CYAN}Embedding Worker Summary:${NC}"
EW_LOG="$LOG_DIR/embedding_worker_${TIMESTAMP}.log"
if [ -f "$EW_LOG" ]; then
    EW_TOTAL=$(wc -l < "$EW_LOG")
    EW_REQUESTS=$(grep -c "POST" "$EW_LOG" 2>/dev/null || echo "0")
    echo "    Log lines:           $EW_TOTAL"
    echo "    POST requests seen:  $EW_REQUESTS"
fi

# ─── Final Summary ──────────────────────────────────────────
echo -e "\n${CYAN}============================================${NC}"
echo -e "${CYAN}   📋 Test Complete — Log Files              ${NC}"
echo -e "${CYAN}============================================${NC}"
echo -e "  📂 $LOG_DIR/"
ls -la "$LOG_DIR"/*${TIMESTAMP}* 2>/dev/null | awk '{print "    " $NF " (" $5 " bytes)"}'
echo ""
echo -e "  ${YELLOW}To view logs:${NC}"
echo -e "    ${CYAN}cat logs/kafka_triggers_${TIMESTAMP}.log${NC}     # Kafka send log"
echo -e "    ${CYAN}cat logs/taskmanager_${TIMESTAMP}.log${NC}        # Flink processing"
echo -e "    ${CYAN}cat logs/embedding_worker_${TIMESTAMP}.log${NC}   # Embedding API"
echo -e "    ${CYAN}cat logs/final_status_${TIMESTAMP}.log${NC}       # Final status"
echo ""
echo -e "${GREEN}🎉 Full pipeline test complete!${NC}"
