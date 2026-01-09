#!/bin/bash

echo "========================================"
echo "Stopping Lambda Architecture Services"
echo "========================================"
echo ""

echo "Stopping all containers..."
docker compose down

echo ""
echo "✅ Services stopped successfully!"
echo ""
echo "To remove all data and start fresh, run:"
echo "  docker compose down -v"
echo ""