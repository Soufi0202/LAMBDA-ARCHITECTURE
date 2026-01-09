#!/bin/bash

echo "========================================="
echo "Creating Kafka Topics"
echo "Lambda Architecture - Sentiment Analysis"
echo "========================================="
echo ""

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker is not running!"
    echo "Please start Docker Desktop and try again."
    exit 1
fi

# Check if Kafka container is running
if ! docker ps | grep -q kafka; then
    echo "❌ Kafka container is not running!"
    echo "Please start your services first:"
    echo "  docker compose up -d"
    exit 1
fi

echo "Creating YouTube data topic..."
docker compose exec -T kafka kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic youtube-data \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists

echo ""
echo "Creating NYT data topic..."
docker compose exec -T kafka kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic nyt-data \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists

echo ""
echo "Creating sentiment results topic..."
docker compose exec -T kafka kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic sentiment-results \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists

echo ""
echo "Listing all topics..."
docker compose exec -T kafka kafka-topics --list \
    --bootstrap-server localhost:9092

echo ""
echo "========================================="
echo "✅ Kafka Topics Created Successfully!"
echo "========================================="
echo ""
echo "Topics created:"
echo "  • youtube-data (3 partitions)"
echo "  • nyt-data (3 partitions)"
echo "  • sentiment-results (3 partitions)"
echo ""
echo "Next: Download the sentiment analysis dataset"
echo "  https://www.kaggle.com/datasets/sbhatti/financial-sentiment-analysis"
echo ""
