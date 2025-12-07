# Debezium Go Consumer (MongoDB)

A simple Go application that consumes Debezium change events from MongoDB via Kafka.

## What's Inside

- **Go Consumer** (`examples/go/main.go`): Connects to Kafka and processes Debezium MongoDB events
- **Documentation** (`docs/`): Simple guides to get started

## Prerequisites

- **Go 1.22+**
- **Kafka** (running somewhere - local, cloud, etc.)
- **Kafka Connect** (port 8083) with Debezium MongoDB connector
- **MongoDB** (with replica set enabled, being watched by Debezium)

> **Need help setting up locally without Docker?** See [Local Setup Guide](docs/local-setup-without-docker.md)

## Quick Start

### 1. Install Dependencies

```bash
cd examples/go
go mod tidy
```

### 2. Configure Environment Variables

```bash
export DEBEZIUM_BOOTSTRAP_SERVERS=localhost:9092        # Your Kafka broker
export DEBEZIUM_TOPIC=dbserver1.Practice.Users          # Your Debezium topic
export DEBEZIUM_CONSUMER_GROUP=debezium-go-demo
```

### 3. Run the Consumer

```bash
go run .
```

The consumer will listen for events and print them to the console.

### 4. Generate Events

In your MongoDB (the one Debezium is watching):

```javascript
use Practice

db.Users.insertOne({
  first_name: "John",
  last_name: "Doe",
  email: "john@example.com"
});

db.Users.updateOne(
  { email: "john@example.com" },
  { $set: { email: "john.updated@example.com" } }
);

db.Users.deleteOne({ email: "john.updated@example.com" });
```

Each operation will appear in your Go consumer terminal as a Debezium event.

## How It Works

The Go consumer:
1. Connects to Kafka using `kafka-go`
2. Reads messages from the Debezium topic
3. Parses MongoDB Debezium events (which have `before` and `after` as JSON strings)
4. Prints structured output: Operation, Database, Collection, Key, Before/After

## Debezium Connector Configuration

You need to configure a Debezium MongoDB connector pointing to your MongoDB. Example configuration:

```json
{
  "connector.class": "io.debezium.connector.mongodb.MongoDbConnector",
  "tasks.max": "1",
  "topic.prefix": "dbserver1",
  "mongodb.connection.string": "mongodb://your-mongo-host:27017/?replicaSet=rs0",
  "database.include.list": "Practice",
  "collection.include.list": "Practice.Users",
  "capture.mode": "change_streams_update_full"
}
```

Register this via Kafka Connect REST API:
```bash
curl -X POST http://your-kafka-connect:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connector-config.json
```

## Environment Variables

- `DEBEZIUM_BOOTSTRAP_SERVERS` - Kafka broker addresses (default: `localhost:9092`)
- `DEBEZIUM_TOPIC` - Kafka topic to consume from (default: `dbserver1.Practice.Users`)
- `DEBEZIUM_CONSUMER_GROUP` - Consumer group ID (default: `debezium-go-sample`)

## Documentation

- **[Local Setup Without Docker](docs/local-setup-without-docker.md)** - Complete guide to run Kafka + Kafka Connect + Debezium locally
- **[Getting Started Guide](docs/getting-started-with-debezium.md)** - Introduction to Debezium concepts

## Learn More

- [Debezium Documentation](https://debezium.io/documentation/)
- [Debezium MongoDB Connector](https://debezium.io/documentation/reference/connectors/mongodb.html)
- [Kafka Connect Documentation](https://kafka.apache.org/documentation/#connect)

## License

This is a learning repository. Feel free to use and modify as needed.
