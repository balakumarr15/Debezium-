package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

// readEnv returns the value of an env var or fallback if not set.
func readEnv(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

// newKafkaReader builds a Kafka reader configured for a single Debezium topic.
func newKafkaReader(brokers, group, topic string) (*kafka.Reader, error) {
	if brokers == "" || topic == "" {
		return nil, errors.New("brokers and topic must be provided")
	}

	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        strings.Split(brokers, ","),
		GroupID:        group,
		Topic:          topic,
		StartOffset:    kafka.LastOffset,
		ReadBackoffMin: 250 * time.Millisecond,
		ReadBackoffMax: 2 * time.Second,
		MaxBytes:       10e6,
	}), nil
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Look up configuration from the environment
	brokers := readEnv("DEBEZIUM_BOOTSTRAP_SERVERS", "localhost:9092")
	topic := readEnv("DEBEZIUM_TOPIC", "dbserver1.Practice.Users")
	group := readEnv("DEBEZIUM_CONSUMER_GROUP", "debezium-go-sample")

	if topic == "" {
		log.Fatal("DEBEZIUM_TOPIC environment variable must be set (e.g., dbserver1.inventory.Users)")
	}

	reader, err := newKafkaReader(brokers, group, topic)
	if err != nil {
		log.Fatalf("configure kafka reader: %v", err)
	}
	defer reader.Close()

	// Handle Ctrl+C so the reader shuts down cleanly
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-signals
		log.Println("shutting down reader")
		cancel()
	}()

	log.Printf("listening for MongoDB Debezium events on topic %q (brokers=%s, group=%s)", topic, brokers, group)

	for {
		m, err := reader.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			log.Printf("read message: %v", err)
			time.Sleep(time.Second)
			continue
		}

		// Process MongoDB Debezium event directly
		processedEvent, err := decodeMongoEvent(m.Value)
		if err != nil {
			log.Printf("process event: %v", err)
			// Fallback: try to print raw message
			log.Printf("raw message key: %s, value: %s", string(m.Key), string(m.Value))
			continue
		}

		// Print processed event in a structured format
		printProcessedEvent(processedEvent, string(m.Key))
	}
}

// MongoProcessedEvent is a simplified, Mongo-only view of a Debezium event.
type MongoProcessedEvent struct {
	Operation  string                 // c, u, d, r
	Timestamp  int64                  // ts_ms
	Database   string                 // source.db
	Collection string                 // source.collection
	Key        string                 // _id
	Before     map[string]interface{} // document before change
	After      map[string]interface{} // document after change
}

// decodeMongoEvent parses a Debezium MongoDB event into a simpler struct.
func decodeMongoEvent(raw json.RawMessage) (*MongoProcessedEvent, error) {
	var msg struct {
		Payload struct {
			Before string                 `json:"before"` // JSON string, not object
			After  string                 `json:"after"`  // JSON string, not object
			Source map[string]interface{} `json:"source"`
			Op     string                 `json:"op"`
			TSMS   int64                  `json:"ts_ms"`
		} `json:"payload"`
	}

	if err := json.Unmarshal(raw, &msg); err != nil {
		return nil, err
	}

	event := &MongoProcessedEvent{
		Operation: msg.Payload.Op,
		Timestamp: msg.Payload.TSMS,
	}

	if src := msg.Payload.Source; src != nil {
		if db, ok := src["db"].(string); ok {
			event.Database = db
		}
		if coll, ok := src["collection"].(string); ok {
			event.Collection = coll
		}
	}

	// Parse "before" (it's a JSON string that needs to be unmarshaled)
	if msg.Payload.Before != "" && msg.Payload.Before != "null" {
		var before map[string]interface{}
		if err := json.Unmarshal([]byte(msg.Payload.Before), &before); err == nil {
			event.Before = before
			if id, ok := before["_id"]; ok {
				event.Key = toString(id)
			}
		}
	}

	// Parse "after" (it's a JSON string that needs to be unmarshaled)
	if msg.Payload.After != "" && msg.Payload.After != "null" {
		var after map[string]interface{}
		if err := json.Unmarshal([]byte(msg.Payload.After), &after); err == nil {
			event.After = after
			if event.Key == "" {
				if id, ok := after["_id"]; ok {
					event.Key = toString(id)
				}
			}
		}
	}

	return event, nil
}

func toString(v interface{}) string {
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

// printProcessedEvent prints the processed event in a readable format
func printProcessedEvent(event *MongoProcessedEvent, kafkaKey string) {
	log.Printf("=== Debezium Event ===")
	log.Printf("Operation: %s", event.Operation)
	log.Printf("Database: %s", event.Database)
	log.Printf("Collection: %s", event.Collection)
	log.Printf("Key: %s (Kafka key: %s)", event.Key, kafkaKey)
	log.Printf("Timestamp: %d", event.Timestamp)

	if len(event.Before) > 0 {
		beforeJSON, _ := json.MarshalIndent(event.Before, "", "  ")
		log.Printf("Before:\n%s", string(beforeJSON))
	} else {
		log.Printf("Before: (null)")
	}

	if len(event.After) > 0 {
		afterJSON, _ := json.MarshalIndent(event.After, "", "  ")
		log.Printf("After:\n%s", string(afterJSON))
	} else {
		log.Printf("After: (null)")
	}

	log.Printf("=====================\n")
}
