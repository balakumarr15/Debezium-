# Local Setup Without Docker

This guide shows how to run Kafka, Kafka Connect, and Debezium locally on macOS without Docker.

## Prerequisites

- macOS
- Homebrew (for easy installation)
- Java 11+ (Kafka requires Java)

## Step 1: Install Java

```bash
brew install openjdk@11
```

Add to your `~/.zshrc`:
```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 11)
export PATH="$JAVA_HOME/bin:$PATH"
```

Reload:
```bash
source ~/.zshrc
```

Verify:
```bash
java -version
```

## Step 2: Install Kafka (includes Kafka Connect)

```bash
brew install kafka
```

This installs Kafka and Kafka Connect. Kafka will be at `/opt/homebrew/opt/kafka` (or `/usr/local/opt/kafka` on Intel Macs).

## Step 3: Download Debezium Connectors

Create a directory for connectors:

```bash
mkdir -p ~/kafka-connect-plugins
cd ~/kafka-connect-plugins
```

Download Debezium MongoDB connector:

```bash
curl -L -o debezium-connector-mongodb.tar.gz \
  https://repo1.maven.org/maven2/io/debezium/debezium-connector-mongodb/2.5.4.Final/debezium-connector-mongodb-2.5.4.Final-plugin.tar.gz

tar -xzf debezium-connector-mongodb.tar.gz
```

This creates `debezium-connector-mongodb/` with all the JARs.

## Step 4: Configure Kafka Connect

Find your Kafka installation:

```bash
KAFKA_HOME=$(brew --prefix kafka)
echo $KAFKA_HOME
```

Create a Kafka Connect config file:

```bash
cat > ~/connect-standalone.properties <<EOF
# Kafka Connect standalone configuration
bootstrap.servers=localhost:9092

# Plugin path - where Debezium connectors are
plugin.path=$HOME/kafka-connect-plugins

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

# Internal topics (for distributed mode, but we use standalone)
config.storage.topic=connect-configs
offset.storage.topic=connect-offsets
status.storage.topic=connect-statuses
EOF
```

## Step 5: Start Zookeeper

In **Terminal 1**:

```bash
KAFKA_HOME=$(brew --prefix kafka)
$KAFKA_HOME/bin/zookeeper-server-start.sh $KAFKA_HOME/etc/kafka/zookeeper.properties
```

Leave this running.

## Step 6: Start Kafka

In **Terminal 2**:

```bash
KAFKA_HOME=$(brew --prefix kafka)
$KAFKA_HOME/bin/kafka-server-start.sh $KAFKA_HOME/etc/kafka/server.properties
```

Leave this running.

## Step 7: Start Kafka Connect

In **Terminal 3**:

```bash
KAFKA_HOME=$(brew --prefix kafka)
$KAFKA_HOME/bin/connect-standalone.sh \
  ~/connect-standalone.properties \
  ~/mongodb-connector.properties
```

Wait, we need to create the connector config first! See Step 8.

## Step 8: Create MongoDB Connector Configuration

Create the connector config file:

```bash
cat > ~/mongodb-connector.properties <<EOF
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
```

**Important:** Make sure your MongoDB is running with replica set enabled. If you're using MongoDB locally:

```bash
mongod --replSet rs0 --port 27017
```

Then initialize replica set (in another terminal):

```bash
mongosh --eval "rs.initiate()"
```

## Step 9: Start Kafka Connect (Again)

Now start Kafka Connect with the connector config:

```bash
KAFKA_HOME=$(brew --prefix kafka)
$KAFKA_HOME/bin/connect-standalone.sh \
  ~/connect-standalone.properties \
  ~/mongodb-connector.properties
```

You should see Kafka Connect starting and the MongoDB connector initializing.

## Step 10: Verify Connector is Running

In a new terminal:

```bash
curl http://localhost:8083/connectors
```

You should see:
```json
["mongodb-practice-connector"]
```

Check connector status:

```bash
curl http://localhost:8083/connectors/mongodb-practice-connector/status
```

## Step 11: Run Your Go Consumer

Now you can run the Go consumer:

```bash
cd /Users/balakumar/GitHub/Debezium/examples/go

export DEBEZIUM_BOOTSTRAP_SERVERS=localhost:9092
export DEBEZIUM_TOPIC=dbserver1.Practice.Users
export DEBEZIUM_CONSUMER_GROUP=debezium-go-demo

go run .
```

## Step 12: Test It

In MongoDB:

```javascript
use Practice

db.Users.insertOne({
  first_name: "Test",
  last_name: "User",
  email: "test@example.com"
});
```

You should see the event in your Go consumer!

## Troubleshooting

### Kafka Connect can't find connectors

Make sure `plugin.path` in `connect-standalone.properties` points to the directory containing `debezium-connector-mongodb/`:

```bash
ls ~/kafka-connect-plugins/debezium-connector-mongodb/
```

Should show JAR files.

### MongoDB replica set not initialized

```bash
mongosh --eval "rs.status()"
```

If it says "not a replica set", initialize it:

```bash
mongosh --eval "rs.initiate()"
```

### Port already in use

Kill existing processes:

```bash
lsof -ti:9092 | xargs kill -9
lsof -ti:2181 | xargs kill -9
lsof -ti:8083 | xargs kill -9
```

## Stopping Everything

1. Stop Kafka Connect: `Ctrl+C` in Terminal 3
2. Stop Kafka: `Ctrl+C` in Terminal 2
3. Stop Zookeeper: `Ctrl+C` in Terminal 1

## Alternative: Use Confluent Platform

If you prefer a simpler setup, you can use Confluent Platform (includes Kafka + Kafka Connect + UI):

```bash
brew install confluent-platform
```

Then start with:

```bash
confluent local services start
```

This starts everything automatically.

