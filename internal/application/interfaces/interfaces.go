package interfaces

import (
	"context"
)

// Consumer предоставляет интерфейс консьюмера.
type Consumer interface {
	// консюмер запускается в режиме поочередной обработки сообщений
	StartBatchMessage(ctx context.Context) error
}
