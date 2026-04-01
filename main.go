package main

import (
	"context"
	"fmt"
	"time"
	"github.com/segmentio/kafka-go"
)

// Estrutura do Input (Várias fontes: Vendedor, Balança, IA)
type ProductInput struct {
	ID        string
	Category  string
	Weight    float64 // Peso em kg
	Source    string  // Origem do dado
}

// Lógica de "Golden Record" e Detecção de Anomalias (Simulando ML)
func processGoldenRecord(input ProductInput) (float64, string) {
	// Exemplo de Detecção de Anomalia: Um smartphone não pode pesar 20kg
	if input.Category == "smartphone" && input.Weight > 2.0 {
		fmt.Printf("⚠️ ANOMALIA DETECTADA para o produto %s: Peso irreal (%.2fkg)\n", input.ID, input.Weight)
		return 0.2, "CORRECTED_BY_ML_HEURISTIC" // Valor sugerido pela IA
	}
	return input.Weight, "VALIDATED_BY_SYSTEM"
}

func main() {
	topic := "shipping-golden-records"
	
	writer := &kafka.Writer{
		Addr:     kafka.TCP("localhost:9092"),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
	}
	defer writer.Close()

	// Simulando entrada de dado inconsistente
	entrada := ProductInput{ID: "IPHONE-15", Category: "smartphone", Weight: 15.5, Source: "vendedor_input"}

	pesoFinal, status := processGoldenRecord(entrada)

	// JSON do Golden Record com Rastreabilidade (exigência da vaga!)
	goldenRecordJSON := fmt.Sprintf(
		`{"product_id": "%s", "final_weight": %.2f, "status": "%s", "timestamp": "%s"}`,
		entrada.ID, pesoFinal, status, time.Now().Format(time.RFC3339),
	)

	fmt.Println("📦 Gerando Golden Record para Shipping...")
	
	err := writer.WriteMessages(context.Background(), kafka.Message{Value: []byte(goldenRecordJSON)})
	if err != nil {
		fmt.Println("❌ Erro ao integrar com ecossistema Shipping:", err)
		return
	}

	fmt.Println("✅ Golden Record versionado e enviado para o Kafka!")
}