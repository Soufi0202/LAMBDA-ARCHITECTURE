#!/bin/bash

echo "==========================================="
echo "📊 Spark Streaming Monitor"
echo "==========================================="
echo ""

# Check if service is running
echo "1️⃣ Service Status:"
echo "-------------------------------------------"
if docker compose ps spark-streaming | grep -q "Up"; then
    echo "✅ Spark Streaming is RUNNING"
    
    # Get uptime
    UPTIME=$(docker compose ps spark-streaming | grep "Up" | awk '{for(i=4;i<=NF;i++) printf "%s ", $i; print ""}')
    echo "⏱️  Uptime: $UPTIME"
else
    echo "❌ Spark Streaming is NOT RUNNING"
    echo ""
    echo "To start it:"
    echo "  docker compose up -d spark-streaming"
    exit 1
fi

echo ""

# Check last 10 log lines
echo "2️⃣ Recent Activity (last 10 lines):"
echo "-------------------------------------------"
docker compose logs --tail=10 spark-streaming 2>/dev/null | grep -v "INFO\|WARN" || echo "No recent activity"

echo ""

# Check if processing batches
echo "3️⃣ Batch Processing:"
echo "-------------------------------------------"
BATCH_COUNT=$(docker compose logs --tail=50 spark-streaming 2>/dev/null | grep -c "Batch:")
if [ "$BATCH_COUNT" -gt 0 ]; then
    echo "✅ Processing batches (found $BATCH_COUNT recent batches)"
else
    echo "⚠️  No recent batch processing detected"
    echo "   This is normal if no new data has arrived"
fi

echo ""

# Check for errors
echo "4️⃣ Error Check:"
echo "-------------------------------------------"
ERROR_COUNT=$(docker compose logs --tail=100 spark-streaming 2>/dev/null | grep -ci "error\|exception\|failed")
if [ "$ERROR_COUNT" -eq 0 ]; then
    echo "✅ No errors detected"
else
    echo "⚠️  Found $ERROR_COUNT potential errors/exceptions"
    echo "   Run 'docker compose logs spark-streaming' to investigate"
fi

echo ""

# Check Kafka connection
echo "5️⃣ Kafka Connection:"
echo "-------------------------------------------"
# Check for actual data processing (proof of connection)
if docker compose logs --tail=50 spark-streaming 2>/dev/null | grep -q "|youtube\|nyt|"; then
    echo "✅ Connected to Kafka (processing data)"
elif docker compose logs --tail=200 spark-streaming 2>/dev/null | grep -q "kafka:9092"; then
    echo "✅ Connected to Kafka (connection established)"
else
    echo "⚠️  Kafka connection not detected"
    echo "   (This may be normal if service just started)"
fi

echo ""

# Resource usage
echo "6️⃣ Resource Usage:"
echo "-------------------------------------------"
STATS=$(docker stats spark-streaming --no-stream --format "table {{.CPUPerc}}\t{{.MemUsage}}" 2>/dev/null | tail -1)
if [ ! -z "$STATS" ]; then
    echo "CPU & Memory: $STATS"
else
    echo "Unable to get stats"
fi

echo ""
echo "==========================================="
echo "📋 Quick Commands:"
echo "==========================================="
echo ""
echo "View live logs:"
echo "  docker compose logs -f spark-streaming"
echo ""
echo "View last 50 lines:"
echo "  docker compose logs --tail=50 spark-streaming"
echo ""
echo "Restart service:"
echo "  docker compose restart spark-streaming"
echo ""
echo "Stop service:"
echo "  docker compose stop spark-streaming"
echo ""
echo "Start service:"
echo "  docker compose up -d spark-streaming"
echo ""
echo "==========================================="