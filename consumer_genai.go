package main

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	// 1. CONFIGURAÇÃO DO LEITOR (CONSUMER)
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{"localhost:9092"},
		Topic:    "shipping-images-input", // Tópico de entrada com os links
		GroupID:  "genai-extractor-group", // Identificador do time de IA
		MaxWait:  5 * time.Second,
	})
	defer reader.Close()

	// 2. CONFIGURAÇÃO DO ESCRITOR (PRODUCER)
	// Para enviar o resultado para o Golden Record
	writer := &kafka.Writer{
		Addr:  kafka.TCP("localhost:9092"),
		Topic: "shipping-golden-records",
	}
	defer writer.Close()

	fmt.Println("🤖 Consumer GenAI Online: Aguardando links de imagens...")

	for {
		// O código fica "parado" aqui até chegar uma mensagem
		m, err := reader.ReadMessage(context.Background())
		if err != nil {
			break
		}

		linkImagem := string(m.Value)
		fmt.Printf("📸 Nova imagem recebida para processar: %s\n", linkImagem)

		// SIMULAÇÃO DA IA: Extraindo peso da "foto"
		fmt.Println("🧠 IA analisando pixels e metadados...")
		time.Sleep(2 * time.Second) // Simula o tempo de processamento da IA
		
		pesoExtraido := 0.450 // A IA "leu" que o produto pesa 450g
		
		// 3. ENVIANDO PARA O GOLDEN RECORD
		resultadoJSON := fmt.Sprintf(
			`{"product_id": "AUTO-EXTRACTED", "final_weight": %.3f, "status": "EXTRACTED_BY_GENAI", "source_link": "%s"}`,
			pesoExtraido, linkImagem,
		)

		err = writer.WriteMessages(context.Background(), kafka.Message{Value: []byte(resultadoJSON)})
		if err == nil {
			fmt.Println("✨ Atributo extraído e enviado para o Pipeline de Golden Record!")
		}
		fmt.Println("---------------------------------------------------------")
	}
}