#!/bin/bash

echo "========================================="
echo "🔍 Pre-Flight Check for Spark Streaming"
echo "========================================="
echo ""

ERRORS=0

# Function to check service
check_service() {
    local service=$1
    echo -n "Checking $service... "
    if docker compose ps $service | grep -q "Up"; then
        echo "✅"
    else
        echo "❌ NOT RUNNING"
        ERRORS=$((ERRORS + 1))
    fi
}

# Check all required services
echo "1️⃣ Checking Docker Services:"
echo ""
check_service "zookeeper"
check_service "kafka"
check_service "spark-master"
check_service "spark-worker"
check_service "nifi"
echo ""

if [ $ERRORS -gt 0 ]; then
    echo "❌ Some services are not running!"
    echo "Start them with: docker compose up -d"
    exit 1
fi

# Check Kafka topics
echo "2️⃣ Checking Kafka Topics:"
echo ""

YOUTUBE_EXISTS=$(docker compose exec -T kafka kafka-topics \
    --bootstrap-server localhost:9092 \
    --list 2>/dev/null | grep -c "youtube-data")

NYT_EXISTS=$(docker compose exec -T kafka kafka-topics \
    --bootstrap-server localhost:9092 \
    --list 2>/dev/null | grep -c "nyt-data")

if [ "$YOUTUBE_EXISTS" -eq 1 ]; then
    echo "✅ youtube-data topic exists"
else
    echo "❌ youtube-data topic missing"
    ERRORS=$((ERRORS + 1))
fi

if [ "$NYT_EXISTS" -eq 1 ]; then
    echo "✅ nyt-data topic exists"
else
    echo "❌ nyt-data topic missing"
    ERRORS=$((ERRORS + 1))
fi

echo ""

# Check message counts
echo "3️⃣ Checking Data in Kafka:"
echo ""

YOUTUBE_COUNT=$(docker compose exec -T kafka kafka-run-class kafka.tools.GetOffsetShell \
    --broker-list localhost:9092 \
    --topic youtube-data \
    --time -1 2>/dev/null | awk -F':' '{sum += $3} END {print sum}')

NYT_COUNT=$(docker compose exec -T kafka kafka-run-class kafka.tools.GetOffsetShell \
    --broker-list localhost:9092 \
    --topic nyt-data \
    --time -1 2>/dev/null | awk -F':' '{sum += $3} END {print sum}')

echo "YouTube messages: ${YOUTUBE_COUNT:-0}"
echo "NYT messages: ${NYT_COUNT:-0}"
echo ""

if [ "${YOUTUBE_COUNT:-0}" -eq 0 ] && [ "${NYT_COUNT:-0}" -eq 0 ]; then
    echo "⚠️  No messages in Kafka yet"
    echo ""
    echo "To fix:"
    echo "1. Open Nifi: http://localhost:8081/nifi"
    echo "2. Start both YouTube and NYT flows"
    echo "3. Wait 5 minutes for data collection"
    echo "4. Run this check again"
    echo ""
fi

# Sample messages
echo "4️⃣ Sample Messages from Kafka:"
echo ""

if [ "${YOUTUBE_COUNT:-0}" -gt 0 ]; then
    echo "📺 YouTube sample:"
    docker compose exec -T kafka kafka-console-consumer \
        --bootstrap-server localhost:9092 \
        --topic youtube-data \
        --max-messages 1 \
        --timeout-ms 5000 2>/dev/null | head -3
    echo ""
fi

if [ "${NYT_COUNT:-0}" -gt 0 ]; then
    echo "📰 NYT sample:"
    docker compose exec -T kafka kafka-console-consumer \
        --bootstrap-server localhost:9092 \
        --topic nyt-data \
        --max-messages 1 \
        --timeout-ms 5000 2>/dev/null | head -3
    echo ""
fi

# Check Spark
echo "5️⃣ Checking Spark:"
echo ""

SPARK_MASTER_URL=$(docker compose exec -T spark-master curl -s http://localhost:8080/json/ 2>/dev/null)
if [ ! -z "$SPARK_MASTER_URL" ]; then
    echo "✅ Spark Master UI accessible at http://localhost:8080"
else
    echo "⚠️  Spark Master UI not accessible"
fi

WORKERS=$(docker compose exec -T spark-master curl -s http://localhost:8080/json/ 2>/dev/null | grep -o "\"workers\":\[.*\]" | grep -c "worker")
echo "Spark workers: ${WORKERS:-0}"
echo ""

# Final check
echo "========================================="
if [ $ERRORS -eq 0 ]; then
    echo "✅ All checks passed!"
    echo ""
    echo "Ready to start Spark Streaming:"
    echo "  ./run_streaming.sh"
else
    echo "❌ Found $ERRORS issue(s)"
    echo ""
    echo "Fix the issues above and run this check again"
fi
echo "========================================="
