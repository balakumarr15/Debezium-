#!/bin/bash

set -e

echo "=== Kafka Connect Startup Script ==="
echo ""

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Get Kafka home
KAFKA_HOME=$(brew --prefix kafka 2>/dev/null)
if [ -z "$KAFKA_HOME" ]; then
  echo -e "${RED}Error: Kafka not found. Install with: brew install kafka${NC}"
  exit 1
fi

echo -e "${GREEN}✓ Kafka found at: $KAFKA_HOME${NC}"

# Create plugins directory if it doesn't exist
PLUGINS_DIR="$HOME/kafka-connect-plugins"
if [ ! -d "$PLUGINS_DIR" ]; then
  echo -e "${YELLOW}Creating plugins directory at: $PLUGINS_DIR${NC}"
  mkdir -p "$PLUGINS_DIR"
fi

# Download Debezium MongoDB connector if not exists
DEBEZIUM_VERSION="2.5.4.Final"
CONNECTOR_DIR="$PLUGINS_DIR/debezium-connector-mongodb"

if [ ! -d "$CONNECTOR_DIR" ]; then
  echo -e "${YELLOW}Downloading Debezium MongoDB connector v$DEBEZIUM_VERSION...${NC}"
  cd "$PLUGINS_DIR"
  curl -L -o debezium-connector-mongodb.tar.gz \
    "https://repo1.maven.org/maven2/io/debezium/debezium-connector-mongodb/$DEBEZIUM_VERSION/debezium-connector-mongodb-$DEBEZIUM_VERSION-plugin.tar.gz"
  
  tar -xzf debezium-connector-mongodb.tar.gz
  rm debezium-connector-mongodb.tar.gz
  echo -e "${GREEN}✓ Debezium MongoDB connector downloaded${NC}"
else
  echo -e "${GREEN}✓ Debezium MongoDB connector already exists${NC}"
fi

# Create Kafka Connect configuration
CONNECT_CONFIG="$HOME/connect-standalone.properties"
echo -e "${YELLOW}Creating Kafka Connect config at: $CONNECT_CONFIG${NC}"

cat > "$CONNECT_CONFIG" <<EOF
# Kafka Connect standalone configuration
bootstrap.servers=localhost:9092

# Plugin path - where Debezium connectors are
plugin.path=$PLUGINS_DIR

# Offset storage
offset.storage.file.filename=/tmp/connect.offsets
offset.flush.interval.ms=10000

# REST API
rest.port=8083
rest.host.name=localhost

# Key converter
key.converter=org.apache.kafka.connect.json.JsonConverter
key.converter.schemas.enable=true

# Value converter
value.converter=org.apache.kafka.connect.json.JsonConverter
value.converter.schemas.enable=true
EOF

echo -e "${GREEN}✓ Kafka Connect config created${NC}"

# Create MongoDB connector configuration
MONGO_CONNECTOR_CONFIG="$HOME/mongodb-connector.properties"
echo -e "${YELLOW}Creating MongoDB connector config at: $MONGO_CONNECTOR_CONFIG${NC}"

cat > "$MONGO_CONNECTOR_CONFIG" <<EOF
# MongoDB Debezium Connector Configuration
name=mongodb-practice-connector
connector.class=io.debezium.connector.mongodb.MongoDbConnector
tasks.max=1

# MongoDB connection
mongodb.connection.string=mongodb://localhost:27017/?replicaSet=rs0
topic.prefix=dbserver1

# Database and collection to watch
database.include.list=Practice
collection.include.list=Practice.Users

# Capture mode - get full documents
capture.mode=change_streams_update_full
EOF

echo -e "${GREEN}✓ MongoDB connector config created${NC}"
echo ""

# Check if services are running
echo "=== Checking Services ==="
echo ""

# Check Kafka (Note: Kafka 4.x uses KRaft mode, not Zookeeper)
if lsof -ti:9092 > /dev/null 2>&1; then
  echo -e "${GREEN}✓ Kafka is running (port 9092)${NC}"
else
  echo -e "${RED}✗ Kafka is NOT running (port 9092)${NC}"
  echo -e "${YELLOW}  Start with: $KAFKA_HOME/bin/kafka-server-start $KAFKA_HOME/etc/kafka/server.properties${NC}"
  MISSING_SERVICES=1
fi

# Check MongoDB
if lsof -ti:27017 > /dev/null 2>&1; then
  echo -e "${GREEN}✓ MongoDB is running (port 27017)${NC}"
else
  echo -e "${YELLOW}! MongoDB might not be running (port 27017)${NC}"
  echo -e "${YELLOW}  Start with: mongod --replSet rs0 --port 27017${NC}"
fi

echo ""

if [ -n "$MISSING_SERVICES" ]; then
  echo -e "${RED}ERROR: Kafka is not running!${NC}"
  echo -e "${YELLOW}Please start Kafka first, then run this script again.${NC}"
  echo ""
  echo "Start Kafka with:"
  echo "  $KAFKA_HOME/bin/kafka-server-start $KAFKA_HOME/etc/kafka/server.properties"
  echo ""
  echo "Or use Homebrew services:"
  echo "  brew services start kafka"
  exit 1
fi

# Start Kafka Connect
echo -e "${GREEN}=== Starting Kafka Connect on port 8083 ===${NC}"
echo ""
echo -e "${YELLOW}Config file: $CONNECT_CONFIG${NC}"
echo -e "${YELLOW}Connector file: $MONGO_CONNECTOR_CONFIG${NC}"
echo ""
echo -e "${YELLOW}Press Ctrl+C to stop${NC}"
echo ""

exec "$KAFKA_HOME/bin/connect-standalone" \
  "$CONNECT_CONFIG" \
  "$MONGO_CONNECTOR_CONFIG"

