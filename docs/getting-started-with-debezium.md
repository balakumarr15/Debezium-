# Getting Started with Debezium

Debezium is an open-source change data capture (CDC) platform built on top of Apache Kafka. It streams database row-level changes, such as inserts, updates, and deletes, so that other services can react to them in near real-time without direct database coupling.

## Why Debezium?

- **Event-driven architectures:** Keep services eventually consistent without heavy point-to-point integrations.
- **Audit trails:** Persist an immutable stream of every change to critical tables.
- **Caching and search indexes:** Maintain up-to-date caches or search indexes from the change stream.
- **Data replication:** Move data from OLTP systems to analytics warehouses with minimal lag.

## Core Concepts

- **Connector:** Captures changes from a specific database (MySQL, PostgreSQL, MongoDB, etc.) and writes them to Kafka topics.
- **Kafka topic naming:** By default, change events land in topics that follow the pattern `<server>.<schema>.<table>`.
- **Event payload:** Debezium messages contain a `payload.before` field (row state before the change) and `payload.after` field (row state after the change), plus metadata in `payload.source` and `payload.op` (operation type: `c`=create, `u`=update, `d`=delete, `r`=snapshot).
- **Schema registry (optional):** When paired with Confluent Schema Registry, Debezium emits Avro-encoded payloads. In this repo we assume JSON for approachability.

## Running the Go Consumer Example

The `examples/go` sample is a **MongoDB-only** Debezium consumer written in Go. It reads change events produced by the Debezium **MongoDB connector** from a single Kafka topic and logs the operation plus before/after documents.

### Prerequisites

- Go 1.22 or later
- A running Kafka cluster
- A Debezium MongoDB connector configured to watch a Mongo database/collection and publish to a Kafka topic (for example, `dbserver1.inventory.Users`)

### Configure Environment Variables

Set the following variables to point the sample to your Kafka cluster and **MongoDB Debezium topic**:

- `DEBEZIUM_BOOTSTRAP_SERVERS` (default `localhost:9092`)
- `DEBEZIUM_TOPIC` (required - e.g., `dbserver1.inventory.Users`)
- `DEBEZIUM_CONSUMER_GROUP` (default `debezium-go-sample`)

Example:

```bash
export DEBEZIUM_BOOTSTRAP_SERVERS=localhost:9092
export DEBEZIUM_TOPIC=dbserver1.inventory.Users
export DEBEZIUM_CONSUMER_GROUP=debezium-go-demo
```

### Install Dependencies

Inside `examples/go`, download module dependencies:

```bash
cd /path/to/your/checkout/examples/go
go mod tidy
```

> If you are offline, you can swap `go mod tidy` with `go mod vendor` on a machine that has Internet access, then copy the `vendor` folder into the repo.

### Run the Consumer

From the `examples/go` directory:

```bash
go run .
```

Every change Debezium emits for that MongoDB collection appears in your terminal with the operation, database, collection, key, and pretty-printed `before`/`after` documents.

### Sample Output

**MongoDB Event:**
```text
2024/11/11 10:15:40 === Debezium Event ===
2024/11/11 10:15:40 Operation: c
2024/11/11 10:15:40 Database: inventory
2024/11/11 10:15:40 Collection: Users
2024/11/11 10:15:40 Key: 507f1f77bcf86cd799439011 (Kafka key: {"_id":{"$oid":"507f1f77bcf86cd799439011"}})
2024/11/11 10:15:40 Timestamp: 1699700140000
2024/11/11 10:15:40 Before: (null)
2024/11/11 10:15:40 After:
{
  "_id": {"$oid": "507f1f77bcf86cd799439011"},
  "first_name": "Jane",
  "last_name": "Smith",
  "email": "jane@example.com"
}
```

### Adapting the Consumer

- Deserialize into domain-specific structs instead of generic `map[string]interface{}`.
- Emit to other systems (HTTP, gRPC, Redis, etc.) inside the message loop.
- Use multiple topics by spinning up multiple readers if needed.

## Database-Specific Notes

### MongoDB
- Uses `fullDocument` and `fullDocumentBeforeChange` fields
- Requires replica set configuration
- Document IDs are extracted from `_id` field
- May include `patch` field for update operations
- Topic pattern: `<server>.<database>.<collection>`

## Testing the Setup

### Generate MongoDB Events

```bash
docker exec -it mongodb mongosh -u admin -p debezium --authenticationDatabase admin inventory
```

Then run MongoDB commands:
```javascript
db.customers.insertOne({first_name: "Jane", last_name: "Smith", email: "jane@example.com"});
db.customers.updateOne({email: "jane@example.com"}, {$set: {email: "newemail@example.com"}});
db.customers.deleteOne({email: "newemail@example.com"});
```

## Next Steps

- Explore the [Debezium documentation](https://debezium.io/documentation/) for connector specifics and configuration
- Learn about Debezium Outbox pattern for reliable event sourcing
- Combine Debezium with [Kafka Connect SMTs](https://kafka.apache.org/documentation/#connect_transforms) to enrich events in-flight
- See `examples/go/README.md` for detailed Mongo-only consumer documentation

