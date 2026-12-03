package redis

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gomooth/mq/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNewEngine 空 Addr 返回 error（对齐模板「未配置报错不静默」纪律）。
func TestNewEngine(t *testing.T) {
	_, err := NewEngine(EngineConfig{})
	assert.Error(t, err, "空 Addr 应返回 error")
}

// TestNewEngineConsume NewEngine 构造的引擎走完整消费链路：
// Register → Start → LPush → handler 收到消息（Addr 翻译 + 契约行为级验证）。
func TestNewEngineConsume(t *testing.T) {
	mr := miniredisRunT(t)

	var received atomic.Int32
	svr, err := NewEngine(EngineConfig{Addr: mr.Addr()})
	require.NoError(t, err)
	require.NotNil(t, svr)

	require.NoError(t, svr.Register("engine-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		received.Add(1)
		return nil
	})))
	assert.Equal(t, uint(1), svr.Count())

	require.NoError(t, svr.Start(context.Background()))

	client := miniredisClientForEngine(t, mr)
	require.NoError(t, client.LPush(context.Background(), "queue:engine-queue", "m1").Err())

	deadline := time.Now().Add(3 * time.Second)
	for received.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	assert.GreaterOrEqual(t, received.Load(), int32(1), "handler 应收到消息")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)
}

// TestNewEngineFailedHandler FailedHandler 经 EngineConfig 透传：
// 必败 handler 重试耗尽后回调被调（默认指数退避约数秒，超时上限 20s）。
func TestNewEngineFailedHandler(t *testing.T) {
	mr := miniredisRunT(t)

	var failedCalled atomic.Int32
	svr, err := NewEngine(EngineConfig{
		Addr: mr.Addr(),
		FailedHandler: func(ctx context.Context, msg types.Message, err error) {
			failedCalled.Add(1)
		},
	})
	require.NoError(t, err)

	require.NoError(t, svr.Register("engine-fail-queue", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("always fail")
	})))
	require.NoError(t, svr.Start(context.Background()))

	client := miniredisClientForEngine(t, mr)
	require.NoError(t, client.LPush(context.Background(), "queue:engine-fail-queue", "m1").Err())

	deadline := time.Now().Add(20 * time.Second)
	for failedCalled.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	assert.GreaterOrEqual(t, failedCalled.Load(), int32(1), "失败回调应被调用")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)
}

// miniredisRunT miniredis 启动助手。
func miniredisRunT(t *testing.T) *miniredis.Miniredis {
	t.Helper()
	return miniredis.RunT(t)
}

// ---------------------------------------------------------------------------
// 构造面归一：NewConsumer opts-only（WithAddr）+ NewProducer 构造校验
// ---------------------------------------------------------------------------

// TestNewProducer_EmptyAddrError 空 Addr 构造即报错（不静默延迟到启动）
func TestNewProducer_EmptyAddrError(t *testing.T) {
	_, err := NewProducer(ProducerConfig{})
	assert.Error(t, err, "空 Addr 应构造报错")
	assert.Contains(t, err.Error(), "addr")
}

// TestNewConsumer_WithAddrForm opts-only 形态构造（addr 经 WithAddr）
func TestNewConsumer_WithAddrForm(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	eng := NewConsumer(WithAddr(mr.Addr())).(*consumerEngine)
	assert.Equal(t, mr.Addr(), eng.addr)
}
