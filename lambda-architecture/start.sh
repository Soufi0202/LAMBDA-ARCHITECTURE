#!/bin/bash

echo "========================================"
echo "Lambda Architecture Setup - Mac M3"
echo "Project 8 - Apache Atlas Data Governance"
echo "========================================"
echo ""

# Check if Docker is running
echo "[1/5] Checking Docker..."
if ! docker info > /dev/null 2>&1; then
    echo "❌ ERROR: Docker is not running!"
    echo "Please start Docker Desktop and try again."
    exit 1
fi
echo "✅ Docker is running"

# Create directories
echo ""
echo "[2/5] Creating project directories..."
mkdir -p airflow/dags airflow/logs airflow/plugins
mkdir -p spark-apps spark-data
mkdir -p zeppelin/notebook zeppelin/conf
mkdir -p streamlit
echo "✅ Directories created"

# Start services
echo ""
echo "[3/5] Starting all services..."
docker compose up -d
echo "✅ Services starting"

# Wait for services
echo ""
echo "[4/5] Waiting for services to initialize (60 seconds)..."
sleep 60

# Check status
echo ""
echo "[5/5] Checking service status..."
docker compose ps

echo ""
echo "========================================"
echo "Setup Complete! 🎉"
echo "========================================"
echo ""
echo "Access your services at:"
echo ""
echo "  Streamlit:     http://localhost:8501"
echo "  Nifi:          http://localhost:8081/nifi"
echo "  Spark Master:  http://localhost:8080"
echo "  Airflow:       http://localhost:8082"
echo "  Zeppelin:      http://localhost:8083"
echo "  Atlas:         http://localhost:21000"
echo ""
echo "Default credentials:"
echo "  Nifi:    admin / adminadminadmin"
echo "  Airflow: admin / admin"
echo "  Atlas:   admin / admin"
echo ""
echo "Press Ctrl+C to exit, or wait to view logs..."
sleep 5
docker compose logs -f