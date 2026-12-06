package redis

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gomooth/framework/retry"
	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/types"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewConsumer(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("test-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
	)
	assert.NotNil(t, consumer)
	assert.Equal(t, uint(1), consumer.Count())
}

// TestRegisterInvalidArgsReturnsError 注册参数非法（空队列名/nil handler）
// 应显式返回 error，而非仅记日志静默丢弃（对齐 IConsumeServer 契约与 kafka 引擎）。
func TestRegisterInvalidArgsReturnsError(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})

	t.Run("empty queue", func(t *testing.T) {
		consumer := NewConsumer(WithAddr(mr.Addr()))
		err := consumer.Register("", handler)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "queue")
		assert.Equal(t, uint(0), consumer.Count())
	})

	t.Run("nil handler", func(t *testing.T) {
		consumer := NewConsumer(WithAddr(mr.Addr()))
		err := consumer.Register("q1", nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "handler")
		assert.Equal(t, uint(0), consumer.Count())
	})
}

func TestConsumer_StartShutdown(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	var consumed atomic.Int32

	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("test-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			consumed.Add(1)
			return nil
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
		WithMaxRetry(0),
	)

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	// 推送消息
	client := miniredisClientForEngine(t, mr)
	err = client.LPush(ctx, "queue:test-queue", "msg1", "msg2", "msg3").Err()
	require.NoError(t, err)

	// 等待消费
	start := time.Now()
	for consumed.Load() < 3 {
		if time.Since(start) > 3*time.Second {
			t.Fatalf("timeout waiting for consumption, consumed: %d", consumed.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = consumer.Shutdown(shutdownCtx)
	assert.NoError(t, err)
}

func TestConsumer_NoRegistrations(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	consumer := NewConsumer(WithAddr(mr.Addr()))
	err := consumer.Start(context.Background())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "no consumers registered")
}

func TestConsumer_DoubleStart(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("q", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
	)

	err := consumer.Start(context.Background())
	require.NoError(t, err)

	err = consumer.Start(context.Background())
	assert.NoError(t, err) // 已运行时重复 Start 返回 nil

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = consumer.Shutdown(shutdownCtx)
}

func TestConsumer_HealthCheck(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("q", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
	)

	// 未启动时不健康
	err := consumer.HealthCheck(context.Background())
	assert.Error(t, err)

	_ = consumer.Start(context.Background())

	// 启动后健康
	err = consumer.HealthCheck(context.Background())
	assert.NoError(t, err)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = consumer.Shutdown(shutdownCtx)

	// 关闭后不健康
	err = consumer.HealthCheck(context.Background())
	assert.Error(t, err)
}

func TestConsumer_SyncRetry(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	var handleAttempts atomic.Int32

	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("retry-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			n := handleAttempts.Add(1)
			if n < 3 {
				return errors.New("fail")
			}
			return nil
		})),
		WithMaxRetry(5),
		WithBackoff(&retry.FixedDelay{Wait: time.Millisecond}),
		WithRetryMode(types.RetryModeSync),
		WithEmptyQueueSleep(50*time.Millisecond),
	)

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	client := miniredisClientForEngine(t, mr)
	err = client.LPush(ctx, "queue:retry-queue", "msg1").Err()
	require.NoError(t, err)

	start := time.Now()
	for handleAttempts.Load() < 3 {
		if time.Since(start) > 3*time.Second {
			t.Fatalf("timeout, attempts: %d", handleAttempts.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = consumer.Shutdown(shutdownCtx)

	assert.GreaterOrEqual(t, handleAttempts.Load(), int32(3))
}

func TestConsumer_FailedHandler(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	var failedCalled atomic.Int32

	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("fail-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return errors.New("always fail")
		})),
		WithMaxRetry(1),
		WithBackoff(&retry.FixedDelay{Wait: time.Millisecond}),
		WithFailedHandler(func(ctx context.Context, msg types.Message, err error) {
			failedCalled.Add(1)
		}),
		WithEmptyQueueSleep(50*time.Millisecond),
	)

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	client := miniredisClientForEngine(t, mr)
	err = client.LPush(ctx, "queue:fail-queue", "msg1").Err()
	require.NoError(t, err)

	start := time.Now()
	for failedCalled.Load() < 1 {
		if time.Since(start) > 3*time.Second {
			t.Fatalf("timeout, failedCalled: %d", failedCalled.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = consumer.Shutdown(shutdownCtx)
}

// miniredisClientForEngine 创建连接到 miniredis 的 redis.Client（消费者测试用）
func miniredisClientForEngine(t *testing.T, mr *miniredis.Miniredis) *redis.Client {
	t.Helper()
	return redis.NewClient(&redis.Options{Addr: mr.Addr()})
}

func TestConsumer_EngineMetricsUnset(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	eng := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("q-engine-metrics", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		})),
	).(*consumerEngine)

	// 引擎级不再挂接 ConsumerMetrics（Base.Metrics 字段保留给 producer 路径使用）
	assert.Nil(t, eng.Metrics)
}

func TestConsumer_PerRegistrationMetrics(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})

	t.Run("sync mode", func(t *testing.T) {
		eng := NewConsumer(WithAddr(mr.Addr()),
			WithConsumer("q-sync-1", handler),
			WithConsumer("q-sync-2", handler),
		).(*consumerEngine)
		require.Len(t, eng.registrations, 2)

		first := registrationMetrics(t, eng.registrations[0].strategy)
		second := registrationMetrics(t, eng.registrations[1].strategy)
		assert.NotSame(t, first, second, "两个注册应持有各自独立的 ConsumerMetrics 实例")
	})

	t.Run("requeue mode", func(t *testing.T) {
		eng := NewConsumer(WithAddr(mr.Addr()),
			WithRetryMode(types.RetryModeRequeue),
			WithConsumer("q-requeue-1", handler),
			WithConsumer("q-requeue-2", handler),
		).(*consumerEngine)
		require.Len(t, eng.registrations, 2)

		first := registrationMetrics(t, eng.registrations[0].strategy)
		second := registrationMetrics(t, eng.registrations[1].strategy)
		assert.NotSame(t, first, second, "两个注册应持有各自独立的 ConsumerMetrics 实例")
	})
}

// registrationMetrics 经策略导出访问器取注册持有的 ConsumerMetrics 实例
// （per-registration 接线的核心断言——实例同一性）。
func registrationMetrics(t *testing.T, s retryStrategy) *metrics.ConsumerMetrics {
	t.Helper()

	m := s.Metrics()
	require.NotNil(t, m, "策略应持有非 nil 的 ConsumerMetrics 实例")
	return m
}

// ---------------------------------------------------------------------------
// 投递计数与 backup 协议测试（消费完成判定：成功或耗尽安置后移除 backup）
// ---------------------------------------------------------------------------

// waitHandlerCount 轮询等待 handler 调用数达到目标（上限 maxWait）
func waitHandlerCount(counter *atomic.Int32, target int32, maxWait time.Duration) bool {
	deadline := time.Now().Add(maxWait)
	for counter.Load() < target && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	return counter.Load() >= target
}

// TestConsumer_ExactDeliveryCount 三条消息恰好三次投递：
// 处理成功后消息必须从 backup 移除，不得再次投递。
func TestConsumer_ExactDeliveryCount(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	var consumed atomic.Int32

	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("count-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			consumed.Add(1)
			return nil
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
		WithMaxRetry(0),
	)

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))

	client := miniredisClientForEngine(t, mr)
	require.NoError(t, client.LPush(ctx, "queue:count-queue", "msg-1", "msg-2", "msg-3").Err())

	require.True(t, waitHandlerCount(&consumed, 3, 3*time.Second),
		"应消费全部三条消息，实际 %d", consumed.Load())

	// 让潜在的重复投递（backup 未清理）发生：等 4 个空轮询周期
	time.Sleep(4 * 50 * time.Millisecond)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, consumer.Shutdown(shutdownCtx))

	assert.Equal(t, int32(3), consumed.Load(), "三条消息应恰好三次投递，不得重复")
	backupLen, err := client.LLen(ctx, "queue:count-queue_backup").Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), backupLen, "消费完成后 backup 应清空")
}

// TestConsumer_SamePayloadMessages 相同内容的两条消息各投递一次：
// LREM 按值删除一个匹配，同值消息计数守恒（幂等消费约定兜底）。
func TestConsumer_SamePayloadMessages(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	var consumed atomic.Int32

	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("same-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			consumed.Add(1)
			return nil
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
		WithMaxRetry(0),
	)

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))

	client := miniredisClientForEngine(t, mr)
	require.NoError(t, client.LPush(ctx, "queue:same-queue", "dup", "dup").Err())

	require.True(t, waitHandlerCount(&consumed, 2, 3*time.Second),
		"两条消息均应被消费，实际 %d", consumed.Load())
	time.Sleep(4 * 50 * time.Millisecond)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, consumer.Shutdown(shutdownCtx))

	assert.Equal(t, int32(2), consumed.Load(), "同内容消息应各自投递一次")
}

// TestConsumer_RequeueModeDeliveryCount 再入队模式重试不放大投递：
// 失败消息经 RPush 回主队列重试，成功后两次调用即止（而非 backup 残留导致
// 的重复计数）。
func TestConsumer_RequeueModeDeliveryCount(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	var attempts atomic.Int32

	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("requeue-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			n := attempts.Add(1)
			if n < 2 {
				return errors.New("fail first")
			}
			return nil
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
		WithMaxRetry(2),
		WithBackoff(&retry.FixedDelay{Wait: 10 * time.Millisecond}),
		WithRetryMode(types.RetryModeRequeue),
	)

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))

	client := miniredisClientForEngine(t, mr)
	require.NoError(t, client.LPush(ctx, "queue:requeue-queue", "msg-1").Err())

	require.True(t, waitHandlerCount(&attempts, 2, 3*time.Second),
		"失败后应经再入队重试成功，实际 %d", attempts.Load())
	// 再入队消息经 BLMOVE 回 backup，处理完成后应被清理——等待足够周期防双投
	time.Sleep(6 * 50 * time.Millisecond)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, consumer.Shutdown(shutdownCtx))

	assert.Equal(t, int32(2), attempts.Load(), "重试一次成功总计两次调用，backup 残留会造成 4 次")
}

// TestConsumer_ShutdownMidProcessKeepsBackup 处理中途停机：消息保留在
// backup（未消费完成），重启后会重投——at-least-once 关键路径。
func TestConsumer_ShutdownMidProcessKeepsBackup(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	started := make(chan struct{})
	stop := make(chan struct{})
	var handled atomic.Int32

	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("keep-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			handled.Add(1)
			close(started)
			<-stop // 阻塞模拟处理中停机
			return nil
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
		WithMaxRetry(0),
	)

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))

	client := miniredisClientForEngine(t, mr)
	require.NoError(t, client.LPush(ctx, "queue:keep-queue", "msg-1").Err())

	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("消息应进入处理")
	}

	// 停机等待在途收尾的窗口给短超时：handler 阻塞中，等不到 WG 完成，
	// 走超时分支关客户端返回（真实停机的 drain 上限即此语义，不必等 5 秒）
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	require.NoError(t, consumer.Shutdown(shutdownCtx))
	close(stop) // 停机后释放 handler（返回值不构成消费完成）

	backupLen, err := client.LLen(ctx, "queue:keep-queue_backup").Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), backupLen, "处理中途停机消息应保留在 backup 等待重投")
	assert.Equal(t, int32(1), handled.Load())
}

// deadFailHandler 恒失败且死信安置恒失败（模拟安置依赖故障，如失败落库不可用）
type deadFailHandler struct {
	handlerCalls atomic.Int32
	settleCalls  atomic.Int32
}

func (h *deadFailHandler) Handle(_ context.Context, _ types.Message) error {
	h.handlerCalls.Add(1)
	return errors.New("always fail")
}

func (h *deadFailHandler) OnDeadLetter(_ context.Context, _ types.Message, _ error) error {
	h.settleCalls.Add(1)
	return errors.New("failedstore down")
}

// TestConsumer_SettleFailureKeepsMessageInBackup 安置失败持续期间消息保留在
// backup（非破坏性重投）：安置依赖故障时消息不得从任何队列消失，
// 恢复后可继续重投——at-least-once 关键路径。
func TestConsumer_SettleFailureKeepsMessageInBackup(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	handler := &deadFailHandler{}
	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("settle-queue", handler),
		WithEmptyQueueSleep(50*time.Millisecond),
		WithMaxRetry(0),
	)

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))

	client := miniredisClientForEngine(t, mr)
	require.NoError(t, client.LPush(ctx, "queue:settle-queue", "msg-1").Err())

	// 安置失败 → 节流 → 重投环路：至少两次投递证明环路活着
	require.True(t, waitHandlerCount(&handler.handlerCalls, 2, 4*time.Second),
		"安置失败后应经 backup 重投，实际投递 %d 次", handler.handlerCalls.Load())

	// 持续故障期间（再等两个节流周期）消息必须仍在 backup
	time.Sleep(2 * time.Second)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, consumer.Shutdown(shutdownCtx))

	backupLen, err := client.LLen(ctx, "queue:settle-queue_backup").Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), backupLen,
		"安置失败持续期间消息必须保留在 backup（消费未完成），实际 handler 投递 %d 次",
		handler.handlerCalls.Load())
	assert.GreaterOrEqual(t, handler.settleCalls.Load(), int32(2), "安置应被反复尝试")
}

// TestConsumer_GracefulShutdownAcksInflight 优雅停机窗口内处理完成的
// 消息应完成 backup 清理（不重投）：停机等待在途处理完成后才关客户端。
func TestConsumer_GracefulShutdownAcksInflight(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	var handled atomic.Int32
	release := make(chan struct{})
	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("graceful-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			handled.Add(1)
			// 模拟短暂在途处理（停机请求到达时消息正在处理）
			select {
			case <-release:
			case <-time.After(300 * time.Millisecond):
			}
			return nil
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
		WithMaxRetry(0),
	)

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))

	client := miniredisClientForEngine(t, mr)
	require.NoError(t, client.LPush(ctx, "queue:graceful-queue", "msg-1").Err())

	// 等消息进入处理
	deadline := time.Now().Add(3 * time.Second)
	for handled.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	close(release)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, consumer.Shutdown(shutdownCtx))

	backupLen, err := client.LLen(ctx, "queue:graceful-queue_backup").Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), backupLen,
		"优雅停机应等在途消息完成并清理 backup，否则每次停机固定多投一次")
	assert.Equal(t, int32(1), handled.Load())
}

// TestConsumer_SettleFailureLoggedToEngineLogger 引擎配置的 logger 应收到
// 安置失败 Warn（接线 LoopConfig.Logger，而非落 slog.Default）
func TestConsumer_SettleFailureLoggedToEngineLogger(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))

	handler := &deadFailHandler{}
	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("settle-log-queue", handler),
		WithConsumerLogger(logger),
		WithEmptyQueueSleep(50*time.Millisecond),
		WithMaxRetry(0),
	)

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))

	client := miniredisClientForEngine(t, mr)
	require.NoError(t, client.LPush(ctx, "queue:settle-log-queue", "msg-1").Err())

	// 等首次安置失败发生（日志在首个失败后即应出现）
	deadline := time.Now().Add(4 * time.Second)
	for handler.settleCalls.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, consumer.Shutdown(shutdownCtx))

	assert.Contains(t, logBuf.String(), "settle-log-queue", "引擎 logger 应收到安置失败日志（含队列名）")
}

func TestConsumerHandlerPanicLoopRecovers(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	var calls atomic.Int32

	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("panic-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			if calls.Add(1) == 1 {
				panic("handler panic")
			}
			return nil
		})),
		WithEmptyQueueSleep(50*time.Millisecond),
		WithMaxRetry(0),
	)

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	client := miniredisClientForEngine(t, mr)
	err = client.LPush(ctx, "queue:panic-queue", "msg1", "msg2").Err()
	require.NoError(t, err)

	// 首条消息触发 handler panic：消息级 recover 落日志后上抛，消费循环应
	// 经自愈重启恢复并消费次条（不再静默停摆）
	start := time.Now()
	for calls.Load() < 2 {
		if time.Since(start) > 5*time.Second {
			t.Fatalf("timeout waiting for loop recovery, calls: %d", calls.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = consumer.Shutdown(shutdownCtx)
	assert.NoError(t, err)
}

// TestConsumerHandlerPanicLoopShutdownConcurrent 持续 panic 循环 + 停机：
// handler 每条消息 panic（消息级 recover 落日志后上抛、循环级自愈重启），
// 供数器持续投递维持 panic 循环滚动，随即 Shutdown（cancel-then-Wait）。
// 旧内核每轮计账下停机与重启轮从零加在退避边界竞态；全生命期计账下
// 干净有界退出。
func TestConsumerHandlerPanicLoopShutdownConcurrent(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	var calls atomic.Int32
	consumer := NewConsumer(WithAddr(mr.Addr()),
		WithConsumer("panic-loop-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			calls.Add(1)
			panic("handler panic")
		})),
		WithEmptyQueueSleep(10*time.Millisecond),
		WithMaxRetry(0),
	)

	require.NoError(t, consumer.Start(context.Background()))

	client := miniredisClientForEngine(t, mr)
	feedCtx, feedCancel := context.WithCancel(context.Background())
	defer feedCancel()
	go func() { // 持续投递维持 panic 循环
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-feedCtx.Done():
				return
			case <-ticker.C:
				_ = client.LPush(feedCtx, "queue:panic-loop-queue", "msg").Err()
			}
		}
	}()

	require.Eventually(t, func() bool { return calls.Load() >= 3 }, 5*time.Second, 20*time.Millisecond)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, consumer.Shutdown(shutdownCtx))
	feedCancel()

	n := calls.Load()
	time.Sleep(200 * time.Millisecond)
	assert.LessOrEqual(t, calls.Load(), n+1, "停机后 handler 调用应有界（≤1）")
}
