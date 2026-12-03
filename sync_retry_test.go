package redis

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gomooth/framework/retry"
	"github.com/gomooth/mq/logutil"
	"github.com/gomooth/mq/types"
	"github.com/stretchr/testify/assert"
)

func TestSyncRetryStrategy_Success(t *testing.T) {
	strategy := newSyncRetryStrategy(
		types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		}),
		3,
		&retry.FixedDelay{Wait: time.Millisecond},
		logutil.NewSlogLogger(nilLogger()),
		nil,
	)

	err := strategy.OnMessage(context.Background(), "test", []byte("hello"))
	assert.NoError(t, err)
}

func TestSyncRetryStrategy_RetryThenSuccess(t *testing.T) {
	var attempt atomic.Int32

	strategy := newSyncRetryStrategy(
		types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			n := attempt.Add(1)
			if n < 3 {
				return errors.New("fail")
			}
			return nil
		}),
		5,
		&retry.FixedDelay{Wait: time.Millisecond},
		logutil.NewSlogLogger(nilLogger()),
		nil,
	)

	err := strategy.OnMessage(context.Background(), "test", []byte("hello"))
	assert.NoError(t, err)
	assert.Equal(t, int32(3), attempt.Load())
}

func TestSyncRetryStrategy_Exhausted(t *testing.T) {
	var failedCalled atomic.Int32

	strategy := newSyncRetryStrategy(
		types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return errors.New("always fail")
		}),
		2,
		&retry.FixedDelay{Wait: time.Millisecond},
		logutil.NewSlogLogger(nilLogger()),
		nil,
	)
	strategy.SetFailedHandler(func(ctx context.Context, msg types.Message, err error) {
		failedCalled.Add(1)
	})

	err := strategy.OnMessage(context.Background(), "test", []byte("hello"))
	assert.NoError(t, err) // OnMessage 不返回 exhausted 错误
	assert.Equal(t, int32(1), failedCalled.Load())
}

func TestSyncRetryStrategy_ContextCancel(t *testing.T) {
	strategy := newSyncRetryStrategy(
		types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return errors.New("fail")
		}),
		100,
		&retry.FixedDelay{Wait: 10 * time.Millisecond},
		logutil.NewSlogLogger(nilLogger()),
		nil,
	)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := strategy.OnMessage(ctx, "test", []byte("hello"))
	assert.Error(t, err)
	assert.True(t, errors.Is(err, context.Canceled))
}

func TestSyncRetryStrategy_HandlerTimeout(t *testing.T) {
	strategy := newSyncRetryStrategy(
		types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			time.Sleep(100 * time.Millisecond)
			return nil
		}),
		0,
		&retry.FixedDelay{Wait: time.Millisecond},
		logutil.NewSlogLogger(nilLogger()),
		nil,
	)
	strategy.SetTimeout(10 * time.Millisecond)

	err := strategy.OnMessage(context.Background(), "test", []byte("hello"))
	// handlerTimeout 超时导致 Handle 返回 error，maxRetry=0 直接走 exhausted
	assert.NoError(t, err) // OnMessage 不返回 exhausted 错误
}

// nilLogger 返回一个丢弃所有输出的 logger
func nilLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// TestSyncRetryStrategy_DeadLetterFailurePassthrough 包装层必须透传内核
// 判定：死信安置失败时 OnMessage 返回安置错误（消费未完成）——吞错 shim
// 回归（耗尽一律返回 nil）会使消费循环误判完成并清理 backup，消息丢失。
func TestSyncRetryStrategy_DeadLetterFailurePassthrough(t *testing.T) {
	dlFailErr := errors.New("failedstore down")
	handler := &deadFailHandler{}
	// 注入确定的死信错误（deadFailHandler 的 OnDeadLetter 返回固定错误）
	handlerDead := &settleFailHandler{inner: handler, dlErr: dlFailErr}

	strategy := newSyncRetryStrategy(
		handlerDead,
		0, // 不重试：首次失败即耗尽
		&retry.FixedDelay{Wait: time.Millisecond},
		logutil.NewSlogLogger(nilLogger()),
		nil,
	)
	strategy.SetDeadLetterHandler(handlerDead)

	err := strategy.OnMessage(context.Background(), "test", []byte("hello"))
	assert.ErrorIs(t, err, dlFailErr, "包装层必须透传安置失败错误")
}

// settleFailHandler 恒失败 handler + 可指定错误的死信实现（包装层测试注入）
type settleFailHandler struct {
	inner *deadFailHandler
	dlErr error
}

func (h *settleFailHandler) Handle(ctx context.Context, msg types.Message) error {
	return h.inner.Handle(ctx, msg)
}

func (h *settleFailHandler) OnDeadLetter(_ context.Context, _ types.Message, _ error) error {
	return h.dlErr
}
