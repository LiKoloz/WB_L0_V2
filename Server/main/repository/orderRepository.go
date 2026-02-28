package repository

import (
	"main/models"

	"gorm.io/gorm"
)

// Add - Добавление заказа
func Add(order *models.Order, db *gorm.DB) error {
	return db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Omit("Delivery", "Payment", "Items").Create(order).Error; err != nil {
			return err
		}

		order.Delivery.OrderUID = order.OrderUID
		if err := tx.Create(&order.Delivery).Error; err != nil {
			return err
		}

		order.Payment.Transaction = order.OrderUID
		if err := tx.Create(&order.Payment).Error; err != nil {
			return err
		}

		for i := range order.Items {
			order.Items[i].OrderUID = order.OrderUID
			if err := tx.Create(&order.Items[i]).Error; err != nil {
				return err
			}
		}

		return nil
	})
}

// Get - Получение заказа по uid
func Get(order *models.Order, uid string, db *gorm.DB) error {
	return db.Preload("Delivery").Preload("Payment").Preload("Items").
		First(order, "order_uid = ?", uid).Error
}
