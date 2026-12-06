package redis

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/gomooth/framework/retry"
	"github.com/gomooth/framework/telemetry"
	"github.com/gomooth/mq"
	"github.com/gomooth/mq-redis/internal"
	"github.com/gomooth/mq/consume"
	"github.com/gomooth/mq/engine"
	"github.com/gomooth/mq/logutil"
	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/types"
	"github.com/gomooth/xerror"
	"github.com/redis/go-redis/v9"
)

const maxConsumeErrors = 50

// queueConsumer 单个队列消费者
type queueConsumer struct {
	queueName string
	handler   types.IHandler
	client    *redis.Client
	strategy  retryStrategy
}

// consumerEngine 消费者生命周期引擎（未导出）
type consumerEngine struct {
	engine.Base
	addr string
	opt  *consumerConfig

	registrations []queueConsumer
	regMu         sync.Mutex
}

// 编译时接口检查
var _ types.IConsumeServer = (*consumerEngine)(nil)

func newConsumerEngine(addr string, cfg *consumerConfig) *consumerEngine {
	logger := cfg.logger
	if logger == nil {
		logger = slog.Default()
	}

	eng := &consumerEngine{
		Base: engine.Base{
			Logger:       logger,
			PanicHandler: cfg.panicHandler,
		},
		addr: addr,
		opt:  cfg,
	}

	// 预注册配置中的消费者（非法项记日志跳过，构造不因单项失败中断）
	for _, reg := range cfg.consumers {
		if err := eng.createRegistration(reg.Queue, reg.Handler); err != nil {
			logger.Error("failed to create consumer registration", "queue", reg.Queue, "error", err)
		}
	}

	return eng
}

func (e *consumerEngine) Register(queue string, handler types.IHandler, opts ...types.RegisterOption) error {
	e.regMu.Lock()
	defer e.regMu.Unlock()

	if e.State.Load() != engine.Idle {
		return xerror.NewXCode(mq.ErrMQConsume, "cannot register after consumer started")
	}

	// 解析选项，Redis 不支持 WithGroup
	cfg := types.ApplyRegisterOptions(opts)
	if cfg.Group != "" {
		return xerror.NewXCode(mq.ErrMQConsume, "redis does not support WithGroup option")
	}

	return e.createRegistration(queue, handler)
}

func (e *consumerEngine) Count() uint {
	e.regMu.Lock()
	defer e.regMu.Unlock()
	return uint(len(e.registrations))
}

func (e *consumerEngine) createRegistration(queueName string, handler types.IHandler) error {
	if len(queueName) == 0 {
		return xerror.NewXCode(mq.ErrMQConsume, "queue 不能为空")
	}
	if handler == nil {
		return xerror.NewXCode(mq.ErrMQConsume, "handler 不能为 nil")
	}

	// 创建 Redis 客户端
	opts := e.opt.redisOptions
	if opts == nil {
		opts = internal.BuildConsumerOptions(e.addr)
	}
	// 确保 Addr 正确
	opts.Addr = e.addr
	client := redis.NewClient(opts)

	// 创建重试策略
	var strategy retryStrategy
	backoff := e.opt.backoff
	if backoff == nil {
		backoff = &retry.ExponentialDelay{Base: time.Second, Max: 5 * time.Minute}
	}

	intLogger := logutil.NewSlogLogger(e.Logger)
	// per-registration 指标实例（topic 维度）；redis 无 group 概念，group 恒传空串
	m := metrics.NewConsumerMetrics("redis", "")

	// 注入默认 failedHandler（若用户未设置）
	failedHandler := e.opt.failedHandler
	if failedHandler == nil {
		failedHandler = DefaultFailedHandlerFunc(intLogger)
	}

	switch e.opt.retryMode {
	case types.RetryModeRequeue:
		s := newRequeueRetryStrategy(handler, e.opt.maxRetry, backoff, client, e.opt.queuePrefix, intLogger, m)
		s.SetFailedHandler(failedHandler)
		if dl, ok := handler.(types.DeadLetterHandler); ok {
			s.SetDeadLetterHandler(dl)
		}
		s.SetTimeout(e.opt.handlerTimeout)
		strategy = s
	default: // RetryModeSync
		s := newSyncRetryStrategy(handler, e.opt.maxRetry, backoff, intLogger, m)
		s.SetFailedHandler(failedHandler)
		if dl, ok := handler.(types.DeadLetterHandler); ok {
			s.SetDeadLetterHandler(dl)
		}
		s.SetTimeout(e.opt.handlerTimeout)
		strategy = s
	}

	e.registrations = append(e.registrations, queueConsumer{
		queueName: queueName,
		handler:   handler,
		client:    client,
		strategy:  strategy,
	})
	return nil
}

func (e *consumerEngine) Start(ctx context.Context) error {
	if !e.TryStart() {
		if e.State.Load() == engine.Running {
			return nil
		}
		return xerror.NewXCode(mq.ErrMQConsume, "consumer already closed")
	}

	engineCtx, cancel := context.WithCancel(ctx)
	e.CancelFunc = cancel

	e.regMu.Lock()
	regs := make([]queueConsumer, len(e.registrations))
	copy(regs, e.registrations)
	e.regMu.Unlock()

	if len(regs) == 0 {
		cancel()
		e.State.Store(engine.Idle)
		return xerror.NewXCode(mq.ErrMQConsume, "no consumers registered")
	}

	// 验证连接
	for _, reg := range regs {
		if err := reg.client.Ping(ctx).Err(); err != nil {
			cancel()
			e.State.Store(engine.Idle)
			return xerror.WrapWithXCode(err, mq.ErrMQConsume)
		}
	}

	// 启动消费循环（自愈：handler panic 经消息级 recover 上抛后由
	// SafeGoRestart 退避重启，队列不再静默停摆；WG 计账内聚于内核）
	for _, reg := range regs {
		r := reg
		e.SafeGoRestart(engineCtx, fmt.Sprintf("consume-%s", r.queueName), func() {
			e.consumeLoop(engineCtx, r)
		}, e.opt.panicHandler)
	}

	return nil
}

func (e *consumerEngine) Shutdown(ctx context.Context) error {
	if !e.RequestShutdown() {
		if e.State.Load() == engine.Idle {
			e.State.Store(engine.Closed)
		}
		return nil
	}

	if e.CancelFunc != nil {
		e.CancelFunc()
	}

	e.regMu.Lock()
	regs := make([]queueConsumer, len(e.registrations))
	copy(regs, e.registrations)
	e.regMu.Unlock()

	// 先等在途处理收尾（消费循环退出，含消费完成通知的备份清理），
	// 再关客户端——先关会让停机窗口内处理完成的消息必然多投一次
	done := make(chan struct{})
	go func() {
		e.WG.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
	}

	// 关闭 Redis 客户端与 requeueRetryStrategy 的 AttemptTracker
	for _, reg := range regs {
		if reg.client != nil {
			_ = reg.client.Close()
		}
		if closer, ok := reg.strategy.(interface{ Close() }); ok {
			closer.Close()
		}
	}

	e.State.Store(engine.Closed)
	return nil
}

// consumeLoop 单个队列的消费循环
func (e *consumerEngine) consumeLoop(ctx context.Context, qc queueConsumer) {
	queueKey := fmt.Sprintf("%s%s", e.opt.queuePrefix, qc.queueName)

	fetcher := newRedisFetcher(qc.client, queueKey)

	cfg := consume.LoopConfig{
		MQSystem:   "redis",
		QueueName:  qc.queueName,
		EmptySleep: e.opt.emptyQueueSleep,
		MaxErrors:  maxConsumeErrors,
		Tracer:     telemetry.Tracer("mq.redis.consumer"),
		Logger:     e.Logger,
	}

	consume.ConsumeLoop(ctx, cfg, fetcher, qc.strategy)
}
