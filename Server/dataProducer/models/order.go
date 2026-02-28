package models

import (
	"time"
)

// Order - содержит информацию о заказе, ссылки на Доставку и оплату
type Order struct {
	OrderUID        string    `json:"order_uid" gorm:"primaryKey;column:order_uid" validate:"required,uuid"`
	TrackNumber     string    `json:"track_number" gorm:"column:track_number" validate:"required,min=1,max=50"`
	Entry           string    `json:"entry" gorm:"column:entry" validate:"required,min=1,max=50"`
	Locale          string    `json:"locale" gorm:"column:locale" validate:"required,min=1,max=50"`
	InternalSig     string    `json:"internal_signature" gorm:"column:internal_signature" validate:"required,min=1,max=50"`
	CustomerID      string    `json:"customer_id" gorm:"column:customer_id" validate:"required,min=1,max=50"`
	DeliveryService string    `json:"delivery_service" gorm:"column:delivery_service" validate:"required,min=1,max=50"`
	ShardKey        string    `json:"shardkey" gorm:"column:shardkey" validate:"required,min=1,max=50"`
	SmID            int       `json:"sm_id" gorm:"column:sm_id" validate:"required"`
	DateCreated     time.Time `json:"date_created" gorm:"column:date_created" validate:"required"`
	OofShard        string    `json:"oof_shard" gorm:"column:oof_shard" validate:"required,min=1,max=50"`

	Delivery Delivery `gorm:"foreignKey:OrderUID;references:OrderUID" json:"delivery"`
	Payment  Payment  `gorm:"foreignKey:Transaction;references:OrderUID" json:"payment"`
	Items    []Item   `gorm:"foreignKey:OrderUID;references:OrderUID" json:"items"`
}
