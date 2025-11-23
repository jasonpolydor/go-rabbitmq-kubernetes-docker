package producer

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

var (
	amqpURL      = getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
	exchangeName = "tasks.exchange"
	routingKey   = "tasks.key"
	msgID        int64
)

type PublishRequest struct {
	Event string `json:"event"`
	ID    int64  `json:"id,omitempty"`
	Body  string `json:"body,omitempty"`
}

func getenv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

// connect with retry/backoff
func connect(ctx context.Context) (*amqp.Connection, error) {
	backoff := time.Second

	for {
		conn, err := amqp.Dial(amqpURL)
		if err == nil {
			return conn, nil
		}
		log.Printf("Failed to connect to RabbitMQ: %s . Retrying in %v", err, backoff)

		select {
		case <-time.After(backoff):
			if backoff < time.Minute {
				backoff *= 2
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

/*
*

	    Keeps retrying on failure

		Doubles wait time

		Stops if context canceled
*/
func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	//grateful shutdown
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-signals
		log.Println("Received shutdown signal, exiting gracefully...")
	}()

	//connect to rabbitmq
	conn, err := connect(ctx)
	if err != nil {
		log.Fatalf("Failed to connect to RabbitMQ: %s", err)
	}
	defer conn.Close()
	log.Println("Connected to RabbitMQ")

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Failed to open a channel: %s", err)
	}
	defer ch.Close()

	//declare exchange
	if err := ch.ExchangeDeclare(exchangeName, "direct", true, false, false, false, nil); err != nil {
		log.Fatalf("Failed to declare an exchange: %s", err)
	}

	//enable publish confirmations
	if err := ch.Confirm(false); err != nil {
		log.Fatalf("Failed to write ack: %s", err)
	}

	confirmations := ch.NotifyPublish(make(chan amqp.Confirmation, 1))

	//Http Handler

	http.HandleFunc("/publish", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Only POST method is supported", http.StatusMethodNotAllowed)
			return
		}

		var req PublishRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		//generate id if None provided
		if req.ID == 0 {
			req.ID = atomic.AddInt64(&msgID, 1)
		}

		body, _ := json.Marshal(req)

		//Prevents stuck publisher
		pubCtx, cancelPublish := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancelPublish()

		//publish message
		err = ch.PublishWithContext(
			pubCtx,
			exchangeName,
			routingKey,
			false,
			false,
			amqp.Publishing{
				ContentType:  "application/json",
				MessageId:    strconv.FormatInt(req.ID, 10),
				DeliveryMode: amqp.Persistent,
				Body:         body,
				Timestamp:    time.Now(),
			},
		)
		if err != nil {
			http.Error(w, "Failed to publish", http.StatusInternalServerError)
		}

		//guarantees message reaches the broker.
		//wait confirmation
		confirm := <-confirmations
		if !confirm.Ack {
			//message publish failed
			http.Error(w, "Message NOT confirmed by broker", 500)
			return
		}

		log.Printf("Published message ID= %d Event=%s", req.ID, req.Event)
		w.Write([]byte("Message successfully published\n"))
	})

	//Start server
	log.Println("Listening on port 8080...")
	if err := http.ListenAndServe(":8080", nil); err != nil {
		log.Fatalf("Failed to listen on port 8080: %s", err)
	}
}
