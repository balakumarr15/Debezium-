# Quick Start - Debezium with Go

This guide gets you up and running with Debezium locally without Docker.

## Current Status

✅ **Kafka** - Running on port 9092  
✅ **Kafka Connect** - Running on port 8083  
✅ **MongoDB** - Running on port 27017 (replica set: rs0)  
✅ **Debezium Connector** - Watching `Practice.Users` collection  

## Running Services

### 1. Kafka Connect (Terminal - Currently Running)
The Debezium connector is running in the background. Check logs at:
```bash
tail -f /Users/balakumar/.cursor/projects/Users-balakumar-GitHub-Debezium/terminals/4.txt
```

Or restart it:
```bash
cd /Users/balakumar/GitHub/Debezium\ /
./scripts/start-kafka-connect.sh
```

### 2. Start Your Go Consumer (New Terminal)

```bash
cd /Users/balakumar/GitHub/Debezium\ /examples/go

# Set environment variables
export DEBEZIUM_BOOTSTRAP_SERVERS=localhost:9092
export DEBEZIUM_TOPIC=dbserver1.Practice.Users
export DEBEZIUM_CONSUMER_GROUP=debezium-go-demo

# Run the consumer
go run .
```

### 3. Test It (New Terminal)

Insert a document in MongoDB:

```bash
mongosh --eval "
use Practice;
db.Users.insertOne({
  first_name: 'Jane',
  last_name: 'Doe',
  email: 'jane@example.com',
  created_at: new Date()
});
"
```

You should see the event appear in your Go consumer terminal!

## Verify Services

Check Kafka Connect status:
```bash
curl http://localhost:8083/connectors/mongodb-practice-connector/status
```

List Kafka topics:
```bash
/opt/homebrew/opt/kafka/bin/kafka-topics --list --bootstrap-server localhost:9092
```

## Stopping Services

1. **Go Consumer**: `Ctrl+C` in the Go consumer terminal
2. **Kafka Connect**: `Ctrl+C` in the Kafka Connect terminal (Terminal 4)
3. **Kafka**: 
   ```bash
   lsof -ti:9092 | xargs kill
   ```

## Architecture

```
MongoDB (Practice.Users)
    ↓
Debezium Connector (Kafka Connect:8083)
    ↓
Kafka Topic (dbserver1.Practice.Users)
    ↓
Go Consumer (Your App)
```

## Configuration Files

- **Kafka Connect**: `~/connect-standalone.properties`
- **MongoDB Connector**: `~/mongodb-connector.properties`
- **Debezium Plugins**: `~/kafka-connect-plugins/debezium-connector-mongodb/`

## Troubleshooting

**Port already in use?**
```bash
lsof -ti:8083 | xargs kill -9  # Kafka Connect
lsof -ti:9092 | xargs kill -9  # Kafka
```

**Restart Kafka Connect:**
```bash
./scripts/start-kafka-connect.sh
```

**Check MongoDB replica set:**
```bash
mongosh --eval "rs.status()"
```

## Next Steps

- Modify `examples/go/main.go` to process events your way
- Try update/delete operations in MongoDB
- Check out `docs/` for more detailed documentation

