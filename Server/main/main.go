package main

import (
	"context"
	"encoding/json"
	"fmt"
	"main/models"
	"net/http"
	"sync"

	"main/repository"

	"github.com/go-playground/validator/v10"
	"github.com/segmentio/kafka-go"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"

	"github.com/labstack/echo/v5"
	"github.com/labstack/echo/v5/middleware"
)

var (
	validate *validator.Validate = validator.New()
	mas                          = make(map[string]models.Order)
	wg       sync.WaitGroup
)

func main() {

	dsn := "host=postgres  user=demo_user password=user_password dbname=user_db port=5432 sslmode=disable"
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})

	var orders []models.Order
	db.Order("created_at desc").Limit(5).Find(&orders)

	for _, v := range orders {
		mas[v.OrderUID] = v
	}

	wg.Add(1)
	go GetDataFromKafka(db, &wg)
	if err != nil {
		panic("Error to connect to DB")
	}

	db.AutoMigrate(
		&models.Order{},
		&models.Delivery{},
		&models.Payment{},
		&models.Item{},
	)
	e := echo.New()
	e.Use(middleware.CORSWithConfig(middleware.CORSConfig{
		AllowOrigins: []string{"*"},
		AllowMethods: []string{http.MethodGet, http.MethodPost, http.MethodOptions},
	}))
	e.GET("/:id", func(c *echo.Context) error {
		uid := c.Param("id")

		if order, ok := mas[uid]; ok {
			return c.JSON(http.StatusOK, order)
		}

		var order models.Order
		if err := repository.Get(&order, uid, db); err == nil {
			return c.JSON(http.StatusOK, order)
		}

		return c.String(http.StatusNotFound, "Order not found")
	})

	if err := e.Start(":8081"); err != nil {
		e.Logger.Error("failed to start server", "error", err)
	}

	wg.Wait()

}

// GetDataFromKafka - получение данных из Kafka
func GetDataFromKafka(db *gorm.DB, wg *sync.WaitGroup) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{"kafka:9092"},
		Topic:       "test-topic",
		GroupID:     "my-groupID",
		StartOffset: kafka.FirstOffset, // читаем с самого начала
	})
	defer reader.Close()
	defer wg.Done()

	fmt.Println("Start get data")
	for {
		fmt.Println("Start cycle get data")
		var order models.Order
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			fmt.Printf("Ошибка при получении: %v\n", err)
		} else {

			fmt.Printf("Получили: %s\n", string(msg.Value))

			if err = json.Unmarshal(msg.Value, &order); err != nil {
				fmt.Printf("Invalid order data (unmarshal): %v\n", err)
			} else {

				if err = validate.Struct(order); err != nil {
					fmt.Printf("Invalid order data (validation): %v\n", err)
				} else {

					if err = repository.Add(&order, db); err != nil {
						fmt.Printf("Failed to insert order: %v\n", err)
					} else {
						mas[order.OrderUID] = order
						fmt.Printf("Order %s inserted successfully!\n", order.OrderUID)
					}
				}
			}
		}
	}
}
