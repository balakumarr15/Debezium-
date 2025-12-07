# Debezium Go Consumer (MongoDB Only)

This example shows how to consume **Debezium MongoDB** change events using a small Go program.

There is only one Go file (`main.go`) that:
- Connects to Kafka with `kafka-go`
- Reads from a single Debezium Mongo topic
- Parses the Mongo-specific envelope (`fullDocument`, `fullDocumentBeforeChange`, etc.)
- Logs the operation and before/after JSON documents

## Prerequisites

- Go 1.22+
- A running Kafka cluster
- A Debezium **MongoDB** connector that publishes change events to a Kafka topic  
  (for example: `dbserver1.inventory.Users`)

This repo is **Docker-free** - it's just a Go consumer that connects to your existing Kafka and Debezium infrastructure.

## Quick Start

From the `examples/go` directory:

```bash
cd examples/go

export DEBEZIUM_BOOTSTRAP_SERVERS=localhost:9092          # your Kafka
export DEBEZIUM_TOPIC=dbserver1.inventory.Users           # your Debezium Mongo topic
export DEBEZIUM_CONSUMER_GROUP=debezium-go-demo

go run .
```

Leave this running; it will print every Debezium event it receives from that topic.

## Generate Events in MongoDB

In the MongoDB instance that Debezium is watching (same db/collection as in the connector config), run:

```javascript
db.Users.insertOne({
  first_name: "Balakumar",
  last_name: "Demo",
  email: "bala@example.com",
  created_at: new Date()
});

db.Users.updateOne(
  { email: "bala@example.com" },
  { $set: { email: "bala.updated@example.com" } }
);

db.Users.deleteOne({ email: "bala.updated@example.com" });
```

Each insert/update/delete should show up in the Go consumer logs with:
- Operation (`c`, `u`, or `d`)
- Database (for example, `inventory`)
- Collection (for example, `Users`)
- Key (the Mongo `_id`)
- Before / After (pretty-printed JSON)

## How `main.go` Works (High Level)

- Reads configuration from environment:
  - `DEBEZIUM_BOOTSTRAP_SERVERS`
  - `DEBEZIUM_TOPIC`
  - `DEBEZIUM_CONSUMER_GROUP`
- Creates a `kafka.Reader` for that topic and consumer group.
- For each message:
  - Unmarshals the Debezium payload (Mongo connector format)
  - Builds a small `MongoProcessedEvent` with:
    - Operation (`op`)
    - Timestamp (`ts_ms`)
    - Database / collection
    - `_id`
    - Before / after documents
  - Logs the data in a readable way.

You can take that `MongoProcessedEvent` and:
- Push it to another Kafka topic
- Call an HTTP API
- Store it in another database
- Or just use it for debugging and learning.


