package redis

import (
	"context"
	"errors"

	"github.com/gomooth/mq/types"
)

// ProducerConfig redis 生产者装配参数。
type ProducerConfig struct {
	Addr     string
	Password string
	DB       int
}

// NewProducer 创建生产者实例（空 Addr 构造即报错，不静默延迟到启动）。
func NewProducer(cfg ProducerConfig, opts ...ProducerOption) (types.IProducer, error) {
	if cfg.Addr == "" {
		return nil, errors.New("redis producer addr not configured")
	}
	pc := producerConfig{
		queuePrefix: "queue:",
	}
	for _, opt := range opts {
		opt(&pc)
	}

	engine := newProducerEngine(cfg.Addr, &pc)
	return &producerImpl{engine: engine}, nil
}

// producerImpl 生产者实现，包装 producerEngine 并实现 IProducer 接口
type producerImpl struct {
	engine *producerEngine
}

// 编译时接口检查
var _ types.IProducer = (*producerImpl)(nil)

func (p *producerImpl) Start(ctx context.Context) error {
	return p.engine.Start(ctx)
}

func (p *producerImpl) Shutdown(ctx context.Context) error {
	return p.engine.Shutdown(ctx)
}

func (p *producerImpl) Produce(ctx context.Context, dest string, message []byte, opts ...types.ProduceOption) error {
	return p.engine.Produce(ctx, dest, message, opts...)
}

func (p *producerImpl) ProduceBatch(ctx context.Context, dest string, messages [][]byte, opts ...types.ProduceOption) error {
	return p.engine.ProduceBatch(ctx, dest, messages, opts...)
}
