package main

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/hamba/avro/v2"
)

const (
	// URL Schema Registry
	schemaRegistryURL = "http://localhost:8081"
)

// srSchemaResp — структура ответа Schema Registry для эндпоинта /schemas/ids/{id}
type srSchemaResp struct {
	Schema string `json:"schema"`
}

// schemaCache — простой кэш схем по schemaId, чтобы не ходить в SR на каждое сообщение
type schemaCache struct {
	mu sync.RWMutex
	// parsed хранит уже распарсенные avro.Schema, готовые для Unmarshal
	parsed map[int]avro.Schema
	// raw хранит оригинальную схему строкой (полезно для отладки)
	raw map[int]string
}

// newSchemaCache создаёт кэш схем
func newSchemaCache() *schemaCache {
	return &schemaCache{
		parsed: make(map[int]avro.Schema),
		raw:    make(map[int]string),
	}
}

// getOrFetch возвращает распарсенную Avro-схему по schemaId:
// - если есть в кэше — отдаёт из кэша
// - если нет — скачивает из Schema Registry, парсит и кладёт в кэш
func (c *schemaCache) getOrFetch(schemaID int) (avro.Schema, error) {
	c.mu.RLock()
	if s, ok := c.parsed[schemaID]; ok {
		c.mu.RUnlock()
		return s, nil
	}
	c.mu.RUnlock()

	// Скачиваем схему по ID из Schema Registry
	schemaStr, err := fetchSchemaByID(schemaID)
	if err != nil {
		return nil, err
	}

	// Парсим схему Avro
	parsed, err := avro.Parse(schemaStr)
	if err != nil {
		return nil, fmt.Errorf("ошибка парсинга avro schema id=%d: %w", schemaID, err)
	}

	// Кладём в кэш
	c.mu.Lock()
	c.raw[schemaID] = schemaStr
	c.parsed[schemaID] = parsed
	c.mu.Unlock()

	return parsed, nil
}

// fetchSchemaByID скачивает схему из Schema Registry по schemaId
// GET /schemas/ids/{id} -> {"schema":"..."}
func fetchSchemaByID(id int) (string, error) {
	req, _ := http.NewRequest("GET", fmt.Sprintf("%s/schemas/ids/%d", schemaRegistryURL, id), nil)
	client := &http.Client{Timeout: 10 * time.Second}

	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("не удалось обратиться к schema registry: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("schema registry вернул статус=%d, body=%s", resp.StatusCode, string(b))
	}

	var out srSchemaResp
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("не удалось распарсить ответ schema registry: %w", err)
	}
	return out.Schema, nil
}

// decodeConfluentAvro декодирует payload в Confluent wire format:
// - проверяет magic byte
// - вытаскивает schemaId
// - берёт схему из SR (через кэш)
// - декодирует Avro binary payload в map[string]any
//
// Confluent wire format (Avro):
//
//	byte 0: magic = 0x00
//	bytes 1..4: schemaId (big endian uint32)
//	bytes 5..: avro binary payload
func decodeConfluentAvro(cache *schemaCache, payload []byte) (schemaID int, native any, err error) {
	if payload == nil {
		return 0, nil, fmt.Errorf("payload == nil (tombstone или пустые данные)")
	}
	if len(payload) < 5 {
		return 0, nil, fmt.Errorf("payload слишком короткий для Confluent wire format: len=%d", len(payload))
	}
	if payload[0] != 0x00 {
		return 0, nil, fmt.Errorf("не Confluent wire format: magic byte=%d", payload[0])
	}

	schemaID = int(binary.BigEndian.Uint32(payload[1:5]))

	schema, err := cache.getOrFetch(schemaID)
	if err != nil {
		return schemaID, nil, err
	}

	// Декодируем Avro binary в map
	var m map[string]any
	if err := avro.Unmarshal(schema, payload[5:], &m); err != nil {
		return schemaID, nil, fmt.Errorf("ошибка avro unmarshal schemaId=%d: %w", schemaID, err)
	}

	return schemaID, m, nil
}

// firstHex — утилита для отладки: показать первые N байт в hex
func firstHex(b []byte, n int) string {
	if b == nil {
		return "<nil>"
	}
	if n > len(b) {
		n = len(b)
	}
	return hex.EncodeToString(b[:n])
}

func main() {
	// Создаём Kafka consumer
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": "localhost:9094",
		"group.id":          "my-consumer-group",
		"auto.offset.reset": "earliest",
	})
	if err != nil {
		log.Fatalf("Не удалось создать consumer: %v", err)
	}
	defer consumer.Close()

	// Подписываемся сразу на два топика
	topics := []string{
		"customers.public.orders",
		"customers.public.users",
	}
	if err := consumer.SubscribeTopics(topics, nil); err != nil {
		log.Fatalf("Не удалось подписаться на топики: %v", err)
	}

	// Кэш схем SR
	cache := newSchemaCache()

	// Канал для корректного завершения по Ctrl+C / SIGTERM
	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	log.Printf("Consumer started. Subscribed to: %v\n", topics)

	for {
		select {
		case sig := <-sigchan:
			log.Printf("Пойман сигнал %v: завершаем работу\n", sig)
			return

		default:
			ev := consumer.Poll(500)
			if ev == nil {
				continue
			}

			switch e := ev.(type) {
			case *kafka.Message:
				topic := *e.TopicPartition.Topic

				var keyDecoded any
				var keySID int

				if e.Key != nil && len(e.Key) > 0 {
					sid, obj, derr := decodeConfluentAvro(cache, e.Key)
					if derr != nil {
						// Если ключ не Avro/битый — не падаем, просто логируем
						log.Printf("KEY decode error: topic=%s off=%d err=%v keyLen=%d keyFirst=%s",
							topic, e.TopicPartition.Offset, derr, len(e.Key), firstHex(e.Key, 16))
					} else {
						keySID = sid
						keyDecoded = obj
					}
				}

				if e.Value == nil {
					out, _ := json.MarshalIndent(map[string]any{
						"topic":     topic,
						"partition": e.TopicPartition.Partition,
						"offset":    int64(e.TopicPartition.Offset),
						"keySID":    keySID,
						"key":       keyDecoded,
						"value":     nil,
						"note":      "tombstone (value=null)",
					}, "", "  ")
					log.Println(string(out))
					continue
				}

				valSID, valDecoded, derr := decodeConfluentAvro(cache, e.Value)
				if derr != nil {
					log.Printf("VALUE decode error: topic=%s off=%d err=%v valLen=%d valFirst=%s",
						topic, e.TopicPartition.Offset, derr, len(e.Value), firstHex(e.Value, 16))
					continue
				}

				// Красиво печатаем итог
				out, _ := json.MarshalIndent(map[string]any{
					"topic":     topic,
					"partition": e.TopicPartition.Partition,
					"offset":    int64(e.TopicPartition.Offset),
					"keySID":    keySID,
					"key":       keyDecoded,
					"valSID":    valSID,
					"value":     valDecoded,
				}, "", "  ")
				log.Println(string(out))

			case kafka.Error:
				log.Printf("Kafka error: %v", e)

			default:

			}
		}
	}
}
