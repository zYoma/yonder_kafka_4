package domain

import (
	"context"
	"fmt"
	"time"

	"github.com/zYoma/yandex_kafka_4/internal/logger"
)

// User структура пользователя
type User struct {
	ID        int32   `avro:"id"`
	Name      *string `avro:"name"`
	Email     *string `avro:"email"`
	CreatedAt *int64  `avro:"created_at"`
}

// Order структура заказа
type Order struct {
	ID          int32   `avro:"id"`
	UserID      *int32  `avro:"user_id"`
	ProductName *string `avro:"product_name"`
	Quantity    *int32  `avro:"quantity"`
	OrderDate   *int64  `avro:"order_date"`
}

// ProcessUser имитирует обработку
func ProcessUser(ctx context.Context, users []User) bool {
	for _, u := range users {
		name := "<nil>"
		if u.Name != nil {
			name = *u.Name
		}

		email := "<nil>"
		if u.Email != nil {
			email = *u.Email
		}

		created := "<nil>"
		if u.CreatedAt != nil {
			created = time.UnixMicro(*u.CreatedAt).Format("2006-01-02 15:04:05")
		}

		logger.Get().Sugar().Infof("User ID: %d, Name: %s, Email: %s, CreatedAt: %s",
			u.ID, name, email, created)
	}
	return true
}

// ProcessOrder имитирует обработку заказов
func ProcessOrder(ctx context.Context, orders []Order) bool {
	for _, o := range orders {
		userID := "<nil>"
		if o.UserID != nil {
			userID = fmt.Sprintf("%d", *o.UserID)
		}

		product := "<nil>"
		if o.ProductName != nil {
			product = *o.ProductName
		}

		qty := "<nil>"
		if o.Quantity != nil {
			qty = fmt.Sprintf("%d", *o.Quantity)
		}

		date := "<nil>"
		if o.OrderDate != nil {
			date = time.UnixMicro(*o.OrderDate).Format("2006-01-02 15:04:05")
		}

		logger.Get().Sugar().Infof(
			"Order ID: %d, User ID: %s, Product Name: %s, Quantity: %s, Order Date: %s",
			o.ID, userID, product, qty, date,
		)
	}
	return true
}
