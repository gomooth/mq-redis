package redis

import (
	"context"
	"fmt"
	"time"

	"github.com/gomooth/framework/retry"
	"github.com/gomooth/mq/attempt_tracker"
	"github.com/gomooth/mq/logutil"
	"github.com/gomooth/mq/metrics"
	mqretry "github.com/gomooth/mq/retry"
	"github.com/gomooth/mq/types"
	"github.com/redis/go-redis/v9"
)

// requeueRetryStrategy 再入队重试策略，内部委托给 mqretry.RequeueStrategy
type requeueRetryStrategy struct {
	inner   *mqretry.RequeueStrategy
	handler types.IHandler
}

func newRequeueRetryStrategy(
	handler types.IHandler,
	maxRetry int,
	backoff retry.BackoffStrategy,
	client *redis.Client,
	queuePrefix string,
	_ logutil.Logger,
	m *metrics.ConsumerMetrics,
) *requeueRetryStrategy {
	backoffFn := mqretry.BackoffDelayFunc(func(attempt uint) time.Duration {
		return backoff.Delay(attempt)
	})

	tracker := attempt_tracker.NewAttemptTracker()

	requeueFn := func(ctx context.Context, msg types.Message) error {
		queueKey := fmt.Sprintf("%s%s", queuePrefix, msg.Queue)
		return client.RPush(ctx, queueKey, msg.Data).Err()
	}

	return &requeueRetryStrategy{
		handler: handler,
		inner: mqretry.NewRequeueStrategy(mqretry.RequeueConfig{
			MaxRetry: maxRetry,
			Backoff:  backoffFn,
			Tracker:  tracker,
			Metrics:  m,
			Requeue:  requeueFn,
		}),
	}
}

// Metrics 暴露内核策略持有的消费者指标实例（per-registration 接线白盒断言用）。
func (s *requeueRetryStrategy) Metrics() *metrics.ConsumerMetrics {
	return s.inner.Metrics()
}

func (s *requeueRetryStrategy) SetFailedHandler(fn types.FailedHandlerFunc) {
	s.inner.SetFailedHandler(fn)
}

func (s *requeueRetryStrategy) SetDeadLetterHandler(h types.DeadLetterHandler) {
	s.inner.SetDeadLetterHandler(h)
}

func (s *requeueRetryStrategy) SetTimeout(d time.Duration) {
	s.inner.SetTimeout(d)
}

func (s *requeueRetryStrategy) OnMessage(ctx context.Context, queue string, data []byte) error {
	msg := types.NewRedisMessage(queue, data)
	// 透传内核判定：nil = 消费完成（成功、再入队成功或安置成功），
	// 非 nil = 未完成（上下文取消或安置失败），消费循环据此决定是否清理 backup
	return s.inner.OnMessage(ctx, msg, s.handler.Handle)
}

// Close 停止 AttemptTracker 的后台清理 goroutine
func (s *requeueRetryStrategy) Close() {
	s.inner.Close()
}
