package redis

import (
	"time"

	"github.com/gomooth/mq/types"
)

// NewConsumer 创建消费者服务实例（地址经 WithAddr 注入，构造面与其他
// 引擎归一：opts-only）。
func NewConsumer(opts ...ConsumerOption) types.IConsumeServer {
	cfg := consumerConfig{
		maxRetry:        3,
		emptyQueueSleep: time.Second,
		queuePrefix:     "queue:",
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return newConsumerEngine(cfg.addr, &cfg)
}
