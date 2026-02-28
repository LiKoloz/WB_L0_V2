package main

import (
	"context"
	"dataProducer/models"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	ctx := context.Background()

	orders := []models.Order{
		{
			OrderUID:        "b563feb7-b2b8-4b6a-8d8b-4567", // исправлен на UUID
			TrackNumber:     "WBILMTESTTRACK",
			Entry:           "WBIL",
			Locale:          "ru",
			InternalSig:     "test_signature", // добавлено
			CustomerID:      "cust_abcdefgh",
			DeliveryService: "meest",
			ShardKey:        "1",
			SmID:            80,
			DateCreated:     time.Date(2023, time.March, 15, 10, 30, 0, 0, time.UTC),
			OofShard:        "1", // добавлено
			Delivery: models.Delivery{
				OrderUID: "b563feb7-b2b8-4b6a-8d8b-4567", // добавлено
				Name:     "Иван Иванов",
				City:     "Москва",
				Address:  "ул. Тверская, д. 1",
				Region:   "Московская область",
				Email:    "ivan@example.com",
				Phone:    "+79991234567",
				Zip:      "1234567",
			},
			Payment: models.Payment{
				Transaction:  "trans123456",
				RequestID:    "req_123", // добавлено
				Currency:     "RUB",
				Provider:     "sberpay",
				Amount:       1500,
				PaymentDT:    time.Now().Unix(),
				Bank:         "sberbank",
				DeliveryCost: 200,
				GoodsTotal:   1300,
				CustomFee:    100, // добавлено
			},
			Items: []models.Item{
				{
					ChrtID:      12345,
					TrackNumber: "ITEM-12345",
					Price:       500,
					Name:        "Книга",
					Sale:        0,
					Size:        "M",
					TotalPrice:  500,
					NmID:        98765,
					Brand:       "Издательство",
					Status:      200,
				},
			},
		},
		{
			OrderUID:        "f47ac10b-58cc-4372-a567-0e02b2c3d479", // новый UUID
			TrackNumber:     "TRACK-XYZ-789",
			Entry:           "ENTRY2",
			Locale:          "uk",
			InternalSig:     "test_signature",
			CustomerID:      "cust_zxcvbnm",
			DeliveryService: "cdelivery",
			ShardKey:        "2",
			SmID:            85,
			DateCreated:     time.Date(2023, 4, 10, 14, 20, 0, 0, time.UTC),
			OofShard:        "1",
			Delivery: models.Delivery{
				OrderUID: "f47ac10b-58cc-4372-a567-0e02b2c3d479",
				Name:     "Анна Сидорова",
				City:     "Киев",
				Address:  "пр. Победы, д. 10",
				Region:   "",
				Email:    "anna@example.com",
				Phone:    "+380991234567",
				Zip:      "7654321",
			},
			Payment: models.Payment{
				Transaction:  "trans654321",
				RequestID:    "req_456",
				Currency:     "UAH",
				Provider:     "paypal",
				Amount:       2500,
				PaymentDT:    time.Now().Unix(),
				Bank:         "paypal_bank",
				DeliveryCost: 300,
				GoodsTotal:   2200,
				CustomFee:    200,
			},
			Items: []models.Item{
				{
					ChrtID:      54321,
					TrackNumber: "ITEM-54321",
					Price:       1000,
					Name:        "Смартфон",
					Sale:        10,
					Size:        "L",
					TotalPrice:  990,
					NmID:        123456,
					Brand:       "BrandY",
					Status:      200,
				},
			},
		},
		{
			OrderUID:        "123e4567-e89b-12d3-a456-426614174000",
			TrackNumber:     "TRACK-333",
			Entry:           "WBIL",
			Locale:          "ru",
			InternalSig:     "test_signature",
			CustomerID:      "cust_333",
			DeliveryService: "meest",
			ShardKey:        "3",
			SmID:            90,
			DateCreated:     time.Date(2023, 5, 12, 9, 15, 0, 0, time.UTC),
			OofShard:        "1",
			Delivery: models.Delivery{
				OrderUID: "123e4567-e89b-12d3-a456-426614174000",
				Name:     "Петр Петров",
				City:     "Санкт-Петербург",
				Address:  "Невский пр., д. 50",
				Region:   "Ленинградская область",
				Email:    "petr@example.com",
				Phone:    "+78121234567",
				Zip:      "190000",
			},
			Payment: models.Payment{
				Transaction:  "trans333333",
				RequestID:    "req_333",
				Currency:     "RUB",
				Provider:     "yandexmoney",
				Amount:       5000,
				PaymentDT:    time.Now().Unix(),
				Bank:         "sberbank",
				DeliveryCost: 500,
				GoodsTotal:   4500,
				CustomFee:    300,
			},
			Items: []models.Item{
				{
					ChrtID:      33301,
					TrackNumber: "ITEM-33301",
					Price:       1500,
					Name:        "Ноутбук",
					Sale:        5,
					Size:        "XL",
					TotalPrice:  1425,
					NmID:        333001,
					Brand:       "BrandZ",
					Status:      200,
				},
				{
					ChrtID:      33302,
					TrackNumber: "ITEM-33302",
					Price:       500,
					Name:        "Мышь",
					Sale:        0,
					Size:        "S",
					TotalPrice:  500,
					NmID:        333002,
					Brand:       "BrandM",
					Status:      200,
				},
			},
		},
		{
			OrderUID:        "987e6543-e21b-34c5-b678-426614174001",
			TrackNumber:     "TRACK-444-UA",
			Entry:           "UKR",
			Locale:          "uk",
			InternalSig:     "test_signature",
			CustomerID:      "cust_444_ua",
			DeliveryService: "novaposhta",
			ShardKey:        "4",
			SmID:            95,
			DateCreated:     time.Date(2023, 6, 20, 16, 45, 0, 0, time.UTC),
			OofShard:        "1",
			Delivery: models.Delivery{
				OrderUID: "987e6543-e21b-34c5-b678-426614174001",
				Name:     "Мария Коваль",
				City:     "Одесса",
				Address:  "ул. Дерибасовская, д. 15",
				Region:   "Одесская область",
				Email:    "maria@example.com",
				Phone:    "+380481234567",
				Zip:      "65000",
			},
			Payment: models.Payment{
				Transaction:  "trans444444",
				RequestID:    "req_444",
				Currency:     "UAH",
				Provider:     "privat24",
				Amount:       3500,
				PaymentDT:    time.Now().Unix(),
				Bank:         "privatbank",
				DeliveryCost: 200,
				GoodsTotal:   3300,
				CustomFee:    400,
			},
			Items: []models.Item{
				{
					ChrtID:      44401,
					TrackNumber: "ITEM-44401",
					Price:       1200,
					Name:        "Платье",
					Sale:        15,
					Size:        "M",
					TotalPrice:  1020,
					NmID:        444001,
					Brand:       "FashionBrand",
					Status:      200,
				},
				{
					ChrtID:      44402,
					TrackNumber: "ITEM-44402",
					Price:       800,
					Name:        "Туфли",
					Sale:        10,
					Size:        "38",
					TotalPrice:  720,
					NmID:        444002,
					Brand:       "ShoeBrand",
					Status:      200,
				},
			},
		},
		{
			OrderUID:        "222e4567-e89b-12d3-a456-426614174002",
			TrackNumber:     "TRACK-555-DE",
			Entry:           "DEU",
			Locale:          "de",
			InternalSig:     "test_signature",
			CustomerID:      "cust_555_de",
			DeliveryService: "dhl",
			ShardKey:        "5",
			SmID:            100,
			DateCreated:     time.Date(2023, 7, 5, 12, 30, 0, 0, time.UTC),
			OofShard:        "1",
			Delivery: models.Delivery{
				OrderUID: "222e4567-e89b-12d3-a456-426614174002",
				Name:     "Hans Müller",
				City:     "Berlin",
				Address:  "Friedrichstraße 100",
				Region:   "Berlin",
				Email:    "hans@example.com",
				Phone:    "+493012345678",
				Zip:      "10117",
			},
			Payment: models.Payment{
				Transaction:  "trans555555",
				RequestID:    "req_555",
				Currency:     "EUR",
				Provider:     "paypal",
				Amount:       8900,
				PaymentDT:    time.Now().Unix(),
				Bank:         "deutschebank",
				DeliveryCost: 900,
				GoodsTotal:   8000,
				CustomFee:    500,
			},
			Items: []models.Item{
				{
					ChrtID:      55501,
					TrackNumber: "ITEM-55501",
					Price:       4000,
					Name:        "Фотоаппарат",
					Sale:        0,
					Size:        "M",
					TotalPrice:  4000,
					NmID:        555001,
					Brand:       "CameraBrand",
					Status:      200,
				},
				{
					ChrtID:      55502,
					TrackNumber: "ITEM-55502",
					Price:       2000,
					Name:        "Объектив",
					Sale:        5,
					Size:        "S",
					TotalPrice:  1900,
					NmID:        555002,
					Brand:       "LensBrand",
					Status:      200,
				},
			},
		},
		{
			OrderUID:        "333e4567-e89b-12d3-a456-426614174003",
			TrackNumber:     "TRACK-666-FR",
			Entry:           "FRA",
			Locale:          "fr",
			InternalSig:     "test_signature",
			CustomerID:      "cust_666_fr",
			DeliveryService: "laposte",
			ShardKey:        "6",
			SmID:            105,
			DateCreated:     time.Date(2023, 8, 15, 14, 0, 0, 0, time.UTC),
			OofShard:        "1",
			Delivery: models.Delivery{
				OrderUID: "333e4567-e89b-12d3-a456-426614174003",
				Name:     "Marie Dupont",
				City:     "Paris",
				Address:  "Champs-Élysées 50",
				Region:   "Île-de-France",
				Email:    "marie@example.com",
				Phone:    "+33123456789",
				Zip:      "75008",
			},
			Payment: models.Payment{
				Transaction:  "trans666666",
				RequestID:    "req_666",
				Currency:     "EUR",
				Provider:     "creditcard",
				Amount:       7500,
				PaymentDT:    time.Now().Unix(),
				Bank:         "societegenerale",
				DeliveryCost: 700,
				GoodsTotal:   6800,
				CustomFee:    600,
			},
			Items: []models.Item{
				{
					ChrtID:      66601,
					TrackNumber: "ITEM-66601",
					Price:       2500,
					Name:        "Духи",
					Sale:        10,
					Size:        "S",
					TotalPrice:  2250,
					NmID:        666001,
					Brand:       "PerfumeBrand",
					Status:      200,
				},
				{
					ChrtID:      66602,
					TrackNumber: "ITEM-66602",
					Price:       1800,
					Name:        "Косметичка",
					Sale:        5,
					Size:        "M",
					TotalPrice:  1710,
					NmID:        666002,
					Brand:       "CosmeticBrand",
					Status:      200,
				},
			},
		},
		{
			OrderUID:        "444e4567-e89b-12d3-a456-426614174004",
			TrackNumber:     "TRACK-777-ES",
			Entry:           "ESP",
			Locale:          "es",
			InternalSig:     "test_signature",
			CustomerID:      "cust_777_es",
			DeliveryService: "correos",
			ShardKey:        "7",
			SmID:            110,
			DateCreated:     time.Date(2023, 9, 1, 11, 45, 0, 0, time.UTC),
			OofShard:        "1",
			Delivery: models.Delivery{
				OrderUID: "444e4567-e89b-12d3-a456-426614174004",
				Name:     "Juan García",
				City:     "Madrid",
				Address:  "Gran Vía 80",
				Region:   "Madrid",
				Email:    "juan@example.com",
				Phone:    "+34123456789",
				Zip:      "28013",
			},
			Payment: models.Payment{
				Transaction:  "trans777777",
				RequestID:    "req_777",
				Currency:     "EUR",
				Provider:     "bizum",
				Amount:       4200,
				PaymentDT:    time.Now().Unix(),
				Bank:         "santander",
				DeliveryCost: 300,
				GoodsTotal:   3900,
				CustomFee:    700,
			},
			Items: []models.Item{
				{
					ChrtID:      77701,
					TrackNumber: "ITEM-77701",
					Price:       1500,
					Name:        "Футболка",
					Sale:        20,
					Size:        "L",
					TotalPrice:  1200,
					NmID:        777001,
					Brand:       "ClothingBrand",
					Status:      200,
				},
				{
					ChrtID:      77702,
					TrackNumber: "ITEM-77702",
					Price:       1200,
					Name:        "Джинсы",
					Sale:        15,
					Size:        "M",
					TotalPrice:  1020,
					NmID:        777002,
					Brand:       "JeansBrand",
					Status:      200,
				},
			},
		},
		{
			OrderUID:        "555e4567-e89b-12d3-a456-426614174005",
			TrackNumber:     "TRACK-888-IT",
			Entry:           "ITA",
			Locale:          "it",
			InternalSig:     "test_signature",
			CustomerID:      "cust_888_it",
			DeliveryService: "posteitaliane",
			ShardKey:        "8",
			SmID:            115,
			DateCreated:     time.Date(2023, 10, 10, 9, 0, 0, 0, time.UTC),
			OofShard:        "1",
			Delivery: models.Delivery{
				OrderUID: "555e4567-e89b-12d3-a456-426614174005",
				Name:     "Giuseppe Rossi",
				City:     "Roma",
				Address:  "Via del Corso 200",
				Region:   "Lazio",
				Email:    "giuseppe@example.com",
				Phone:    "+390612345678",
				Zip:      "00186",
			},
			Payment: models.Payment{
				Transaction:  "trans888888",
				RequestID:    "req_888",
				Currency:     "EUR",
				Provider:     "satispay",
				Amount:       6800,
				PaymentDT:    time.Now().Unix(),
				Bank:         "unicredit",
				DeliveryCost: 600,
				GoodsTotal:   6200,
				CustomFee:    800,
			},
			Items: []models.Item{
				{
					ChrtID:      88801,
					TrackNumber: "ITEM-88801",
					Price:       3500,
					Name:        "Сумка",
					Sale:        10,
					Size:        "M",
					TotalPrice:  3150,
					NmID:        888001,
					Brand:       "BagBrand",
					Status:      200,
				},
				{
					ChrtID:      88802,
					TrackNumber: "ITEM-88802",
					Price:       1800,
					Name:        "Кошелек",
					Sale:        5,
					Size:        "S",
					TotalPrice:  1710,
					NmID:        888002,
					Brand:       "WalletBrand",
					Status:      200,
				},
			},
		},
	}

	ctx = context.Background()

	if err := ensureTopic(ctx, "kafka:9092", "test-topic", 1, 1); err != nil {
		panic("Failed to ensure topic: " + err.Error())
	}

	// Инициализация writer'а
	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{"kafka:9092"},
		Topic:   "test-topic",
	})
	defer writer.Close()

	for _, v := range orders {
		js, err := json.Marshal(v)
		if err != nil {
			panic("Ошибка при сериализации")
		}
		err = writer.WriteMessages(ctx, kafka.Message{
			Value: js,
		})
		if err != nil {
			fmt.Println("Ошибка при отправке:", err)
		}
	}
}

func ensureTopic(ctx context.Context, broker, topic string, numPartitions, replicationFactor int) error {
	conn, err := kafka.DialContext(ctx, "tcp", broker)
	if err != nil {
		return fmt.Errorf("dial failed: %w", err)
	}
	defer conn.Close()

	partitions, err := conn.ReadPartitions(topic)
	if err == nil && len(partitions) > 0 {
		return nil // топик уже существует
	}

	if err != nil && !errors.Is(err, kafka.UnknownTopicOrPartition) {
		return fmt.Errorf("failed to read partitions: %w", err)
	}

	// Получаем контроллер для создания топика
	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("failed to get controller: %w", err)
	}

	ctrlConn, err := kafka.DialContext(ctx, "tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return fmt.Errorf("failed to dial controller: %w", err)
	}
	defer ctrlConn.Close()

	err = ctrlConn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     numPartitions,
		ReplicationFactor: replicationFactor,
	})
	if err != nil {
		return fmt.Errorf("failed to create topic: %w", err)
	}

	return nil
}
