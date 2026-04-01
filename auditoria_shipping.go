package main

import (
	"context"
	"fmt"
	"github.com/segmentio/kafka-go"
)

func main() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{"localhost:9092"},
		Topic:    "shipping-golden-records",
		GroupID:  "auditoria-final", // Grupo diferente para não interferir nos outros
	})

	fmt.Println("🔎 AUDITORIA: Lendo registros oficiais do Golden Record...")

	for {
		m, err := reader.ReadMessage(context.Background())
		if err != nil {
			break
		}
		fmt.Printf("📦 DADO OFICIAL RECEBIDO: %s\n", string(m.Value))
	}
}