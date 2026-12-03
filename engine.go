package redis

import (
	"errors"

	goredis "github.com/redis/go-redis/v9"

	"github.com/gomooth/mq"
)

// errEmptyEngineAddr EngineConfig.Addr 为空（模板「未配置报错不静默」纪律）。
var errEmptyEngineAddr = errors.New("redis engine addr not configured")

// EngineConfig redis 消费引擎的装配参数（模板 engines.go wiring 用，
// 将模板侧构造逻辑内聚为驱动自带的静态构造面）。
type EngineConfig struct {
	Addr          string
	Password      string
	DB            int
	FailedHandler mq.FailedHandlerFunc // nil 合法：不接失败回调
}

// NewEngine 按 EngineConfig 构造消费引擎（空 Addr 返回 error，不静默）。
func NewEngine(cfg EngineConfig) (mq.IConsumeServer, error) {
	if cfg.Addr == "" {
		return nil, errEmptyEngineAddr
	}

	opts := []ConsumerOption{
		WithAddr(cfg.Addr),
		WithConsumerRedisConfig(&goredis.Options{
			Addr:     cfg.Addr,
			Password: cfg.Password,
			DB:       cfg.DB,
		}),
	}
	if cfg.FailedHandler != nil {
		opts = append(opts, WithFailedHandler(cfg.FailedHandler))
	}

	return NewConsumer(opts...), nil
}
