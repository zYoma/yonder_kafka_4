package application

import (
	"context"
	"errors"

	"github.com/zYoma/yandex_kafka_4/internal/application/config"
	"github.com/zYoma/yandex_kafka_4/internal/application/interfaces"
	"github.com/zYoma/yandex_kafka_4/internal/logger"
)

// ErrAppStopped возникает при остановке приложения.
var ErrAppStopped = errors.New("app stoped")

// ConsumerApp представляет приложение консьюмер.
type ConsumerApp struct {
	Consumer interfaces.Consumer
	Config   *config.Config
}

// NewConsumer создаёт новое приложение консьюмер с настройками из конфигурации.
func NewConsumer(cfg *config.Config, consumer interfaces.Consumer) *ConsumerApp {
	return &ConsumerApp{
		Consumer: consumer,
		Config:   cfg,
	}
}

// Run запускает приложение консьюмер.
func (c *ConsumerApp) Run(ctx context.Context) error {
	logger.Get().Sugar().Infof("run consumer, group_id: %v", c.Config.GroupId)
	return c.Consumer.StartBatchMessage(ctx)
}
