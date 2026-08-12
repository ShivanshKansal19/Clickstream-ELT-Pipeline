#!/bin/bash

# Clickstream ELT Pipeline - Kafka Setup Script
# This script sets up Kafka infrastructure for the clickstream pipeline

set -e  # Exit on error

echo "🚀 Starting Kafka Infrastructure Setup"
echo "======================================"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Configuration
KAFKA_TOPIC="clickstream-events"
KAFKA_PARTITIONS=3
KAFKA_REPLICATION=1

# Function to print colored output
print_success() {
    echo -e "${GREEN}✅ $1${NC}"
}

print_error() {
    echo -e "${RED}❌ $1${NC}"
}

print_info() {
    echo -e "${YELLOW}ℹ️  $1${NC}"
}

# Check if Docker is installed
echo ""
echo "Step 1: Checking Docker installation..."
if ! command -v docker &> /dev/null; then
    print_error "Docker is not installed. Please install Docker first:"
    echo "  - Mac: https://docs.docker.com/desktop/install/mac-install/"
    echo "  - Windows: https://docs.docker.com/desktop/install/windows-install/"
    echo "  - Linux: https://docs.docker.com/engine/install/"
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    print_error "Docker Compose is not installed."
    exit 1
fi

print_success "Docker and Docker Compose are installed"

# Check if Docker is running
echo ""
echo "Step 2: Checking if Docker is running..."
if ! docker info &> /dev/null; then
    print_error "Docker is not running. Please start Docker Desktop and try again."
    exit 1
fi
print_success "Docker is running"

# Stop existing containers if any
echo ""
echo "Step 3: Cleaning up existing containers..."
docker-compose down -v 2>/dev/null || true
print_success "Cleaned up existing containers"

# Start Kafka infrastructure
echo ""
echo "Step 4: Starting Kafka infrastructure..."
print_info "This may take 30-60 seconds..."

docker-compose up -d zookeeper kafka

# Wait for Kafka to be ready
echo ""
echo "Step 5: Waiting for Kafka to be ready..."
sleep 10

MAX_RETRIES=12
RETRY_COUNT=0

while [ $RETRY_COUNT -lt $MAX_RETRIES ]; do
    if docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 &> /dev/null; then
        print_success "Kafka is ready!"
        break
    fi
    
    RETRY_COUNT=$((RETRY_COUNT + 1))
    echo "  Waiting... (${RETRY_COUNT}/${MAX_RETRIES})"
    sleep 5
done

if [ $RETRY_COUNT -eq $MAX_RETRIES ]; then
    print_error "Kafka failed to start. Check logs with: docker-compose logs kafka"
    exit 1
fi

# Create Kafka topic
echo ""
echo "Step 6: Creating Kafka topic: ${KAFKA_TOPIC}..."

# Delete topic if it exists
docker exec kafka kafka-topics --delete \
    --bootstrap-server localhost:9092 \
    --topic ${KAFKA_TOPIC} 2>/dev/null || true

sleep 2

# Create new topic
docker exec kafka kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic ${KAFKA_TOPIC} \
    --partitions ${KAFKA_PARTITIONS} \
    --replication-factor ${KAFKA_REPLICATION} \
    --config retention.ms=604800000 \
    --config compression.type=gzip

if [ $? -eq 0 ]; then
    print_success "Topic '${KAFKA_TOPIC}' created successfully"
else
    print_error "Failed to create topic"
    exit 1
fi

# Verify topic creation
echo ""
echo "Step 7: Verifying topic configuration..."
docker exec kafka kafka-topics --describe \
    --bootstrap-server localhost:9092 \
    --topic ${KAFKA_TOPIC}

print_success "Topic configuration verified"

# Optional: Start Kafka UI
echo ""
echo "Step 8: Starting Kafka UI (optional monitoring tool)..."
docker-compose up -d kafka-ui
print_success "Kafka UI started at http://localhost:8080"

# Print summary
echo ""
echo "======================================"
echo "🎉 Kafka Setup Complete!"
echo "======================================"
echo ""
echo "📊 Infrastructure Status:"
docker-compose ps
echo ""
echo "📋 Next Steps:"
echo "  1. Install Python dependencies:"
echo "     pip install kafka-python faker python-dateutil"
echo ""
echo "  2. Run the producer:"
echo "     python producer.py"
echo ""
echo "  3. Monitor events in Kafka UI:"
echo "     http://localhost:8080"
echo ""
echo "  4. Or use console consumer:"
echo "     docker exec -it kafka kafka-console-consumer \\"
echo "       --bootstrap-server localhost:9092 \\"
echo "       --topic clickstream-events \\"
echo "       --from-beginning"
echo ""
echo "🛑 To stop all services:"
echo "     docker-compose down"
echo ""
echo "🔄 To restart services:"
echo "     docker-compose restart"
echo ""
print_success "Setup complete! Ready to generate clickstream events."