package consumer

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

var (
	amqpURL      = getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
	exchangeName = "tasks.exchange"
	queueName    = "tasks.queue"
	routingKey   = "tasks.key"
)

type EventMessage struct {
	Event string `json:"event"`
	ID    int64  `json:"id"`
	Body  string `json:"body"`
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// connect with exponential backoof
func connect(ctx context.Context) (*amqp.Connection, error) {
	backoff := time.Second

	for {
		conn, err := amqp.Dial(amqpURL)
		if err == nil {
			return conn, nil
		}

		log.Printf("Failed to connect to RabbitMQ: %s: retry in %v ", err, backoff)

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff):
			if backoff < time.Minute {
				backoff *= 2
			}
		}
	}
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// graceful shutdown
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-signals
		log.Println("Consumer shutting down...")
		cancel()
	}()

	// connect to RabbitMQ
	conn, err := connect(ctx)
	if err != nil {
		log.Fatalf("RabbitMQ connection failed: %v", err)
	}
	defer conn.Close()
	log.Println("Consumer connected to RabbitMQ")

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Channel open failed: %v", err)
	}
	defer ch.Close()

	// declare exchange
	if err := ch.ExchangeDeclare(
		exchangeName,
		"direct",
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		log.Fatalf("Exchange declare failed: %v", err)
	}

	// declare queue
	q, err := ch.QueueDeclare(
		queueName,
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		log.Fatalf("Queue declare failed: %v", err)
	}

	//bind queue to exchange
	if err := ch.QueueBind(
		q.Name,
		routingKey,
		exchangeName,
		false,
		nil); err != nil {
		log.Fatalf("Queue bind failed: %v", err)
	}

	err = ch.Qos(
		5, // prefetch count: max unacked messages per consumer
		0,
		false,
	)

	if err != nil {
		log.Fatalf("QoS failed: %v", err)
	}

	msgs, err := ch.Consume(
		q.Name,
		"worker1",
		false, //manual ack
		false,
		false,
		false,
		nil,
	)

	if err != nil {
		log.Fatalf("Queue consume failed: %v", err)
	}

	//main consumer loop
	for {
		select {
		case <-ctx.Done():
			log.Println("Stop consuming")
			return

		case msg := <-msgs:
			if len(msg.Body) == 0 {
				continue
			}

			var m EventMessage
			if err := json.Unmarshal(msg.Body, &m); err != nil {
				log.Printf("Failed to unmarshal event: %v", err)
				msg.Nack(false, false) //reject no response
				continue
			}

			log.Printf("Received: Event=%s ID=%d Body=%s", m.Event, m.ID, m.Body)

			//simulate
			time.Sleep(2 * time.Second)

			msg.Ack(false)

		}
	}
}
