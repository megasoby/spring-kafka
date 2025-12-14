#!/bin/bash

echo "🛑 Stopping Kafka Platform..."
echo ""

docker-compose down

echo ""
echo "✅ Kafka platform stopped successfully!"
echo ""
echo "To remove all data, run: docker-compose down -v"

