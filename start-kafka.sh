#!/bin/bash

echo "🚀 Starting Kafka with KRaft Mode..."
echo ""

# Docker Compose 실행
docker-compose up -d

echo ""
echo "⏳ Waiting for Kafka to be ready..."
sleep 10

# Kafka 상태 확인
echo ""
echo "✅ Checking Kafka status..."
docker-compose ps

echo ""
echo "📊 Kafka UI is available at: http://localhost:8090"
echo "🔌 Kafka Broker is available at: localhost:9092"
echo ""
echo "To view logs, run: docker-compose logs -f kafka"
echo "To stop, run: docker-compose down"

