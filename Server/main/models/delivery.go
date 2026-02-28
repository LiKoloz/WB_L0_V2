package models

// Delivery - хранит данные о доставке
type Delivery struct {
	ID       int    `json:"id" db:"id" gorm:"primaryKey;column:id"`
	OrderUID string `json:"order_uid" db:"order_uid" validate:"required,uuid" gorm:"column:order_uid;index"`
	Name     string `json:"name" db:"name" validate:"required,min=1,max=50" gorm:"column:name"`
	Phone    string `json:"phone" db:"phone" validate:"required,e164" gorm:"column:phone"`
	Zip      string `json:"zip" db:"zip" validate:"required,min=1,max=50" gorm:"column:zip"`
	City     string `json:"city" db:"city" validate:"required,min=1,max=50" gorm:"column:city"`
	Address  string `json:"address" db:"address" validate:"required,min=1,max=50" gorm:"column:address"`
	Region   string `json:"region" db:"region" validate:"required,min=1,max=50" gorm:"column:region"`
	Email    string `json:"email" db:"email" validate:"required,email" gorm:"column:email"`
}
