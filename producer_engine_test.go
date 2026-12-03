package redis

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gomooth/framework/telemetry"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestNewProducer(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	producer, err := NewProducer(ProducerConfig{Addr: mr.Addr()})
	require.NoError(t, err)
	assert.NotNil(t, producer)
}

func TestProducer_StartShutdown(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	producer, err := NewProducer(ProducerConfig{Addr: mr.Addr()})
	require.NoError(t, err)

	err = producer.Start(context.Background())
	require.NoError(t, err)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = producer.Shutdown(shutdownCtx)
	assert.NoError(t, err)
}

func TestProducer_Produce(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	producer, err := NewProducer(ProducerConfig{Addr: mr.Addr()})
	require.NoError(t, err)
	err = producer.Start(context.Background())
	require.NoError(t, err)

	ctx := context.Background()
	err = producer.Produce(ctx, "test-queue", []byte("hello"))
	assert.NoError(t, err)

	// 验证消息在 Redis 中
	client := miniredisProducerClient(t, mr)
	val, err := client.LRange(ctx, "queue:test-queue", 0, -1).Result()
	require.NoError(t, err)
	assert.Equal(t, 1, len(val))
	assert.Equal(t, "hello", val[0])

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = producer.Shutdown(shutdownCtx)
}

func TestProducer_ProduceBatch(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	producer, err := NewProducer(ProducerConfig{Addr: mr.Addr()})
	require.NoError(t, err)
	err = producer.Start(context.Background())
	require.NoError(t, err)

	ctx := context.Background()
	err = producer.ProduceBatch(ctx, "batch-queue", [][]byte{[]byte("a"), []byte("b"), []byte("c")})
	assert.NoError(t, err)

	client := miniredisProducerClient(t, mr)
	val, err := client.LRange(ctx, "queue:batch-queue", 0, -1).Result()
	require.NoError(t, err)
	assert.Equal(t, 3, len(val))

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = producer.Shutdown(shutdownCtx)
}

func TestProducer_ProduceBeforeStart(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	producer, err := NewProducer(ProducerConfig{Addr: mr.Addr()})
	require.NoError(t, err)
	err = producer.Produce(context.Background(), "q", []byte("m"))
	assert.Error(t, err)
}

func TestProducer_ProduceAfterShutdown(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	producer, err := NewProducer(ProducerConfig{Addr: mr.Addr()})
	require.NoError(t, err)
	_ = producer.Start(context.Background())

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = producer.Shutdown(shutdownCtx)

	err = producer.Produce(context.Background(), "q", []byte("m"))
	assert.Error(t, err)
}

func TestProducer_CustomPrefix(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	producer, err := NewProducer(ProducerConfig{Addr: mr.Addr()}, WithProducerQueuePrefix("myq:"))
	require.NoError(t, err)
	err = producer.Start(context.Background())
	require.NoError(t, err)

	ctx := context.Background()
	err = producer.Produce(ctx, "test", []byte("hello"))
	assert.NoError(t, err)

	client := miniredisProducerClient(t, mr)
	val, err := client.LRange(ctx, "myq:test", 0, -1).Result()
	require.NoError(t, err)
	assert.Equal(t, 1, len(val))

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = producer.Shutdown(shutdownCtx)
}

func TestProducer_ProduceBatchEmpty(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	producer, err := NewProducer(ProducerConfig{Addr: mr.Addr()})
	require.NoError(t, err)
	_ = producer.Start(context.Background())

	err = producer.ProduceBatch(context.Background(), "q", nil)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "no messages")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = producer.Shutdown(shutdownCtx)
}

func TestProducer_DoubleStart(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	producer, err := NewProducer(ProducerConfig{Addr: mr.Addr()})
	require.NoError(t, err)
	err = producer.Start(context.Background())
	require.NoError(t, err)

	err = producer.Start(context.Background())
	assert.NoError(t, err)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = producer.Shutdown(shutdownCtx)
}

// miniredisProducerClient 创建连接到 miniredis 的 redis.Client（生产者测试用）
func miniredisProducerClient(t *testing.T, mr *miniredis.Miniredis) *redis.Client {
	t.Helper()
	return redis.NewClient(&redis.Options{Addr: mr.Addr()})
}

// --- producer 指标 topic 维度（维度化契约）---

func newProducerReader(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	telemetry.SetProvider(telemetry.NewProvider(telemetry.WithMeterProvider(
		sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)),
	)))
	t.Cleanup(func() { telemetry.SetProvider(nil) })
	return reader
}

// topicSum 取指定指标名+topic 的累计值（producer 仅 topic 一维）。
func topicSum(t *testing.T, rm metricdata.ResourceMetrics, name, topic string) int64 {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("%s 应为 Int64 Sum，实际 %T", name, m.Data)
			}
			for _, dp := range sum.DataPoints {
				if v, ok := dp.Attributes.Value(attribute.Key("topic")); ok && v.AsString() == topic {
					return dp.Value
				}
			}
		}
	}
	t.Fatalf("未收集到 %s{topic=%s}", name, topic)
	return 0
}

func collectProducerMetrics(t *testing.T, reader *sdkmetric.ManualReader) metricdata.ResourceMetrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	return rm
}

func TestProducer_TopicMetrics(t *testing.T) {
	reader := newProducerReader(t)
	mr := miniredis.RunT(t)

	producer, err := NewProducer(ProducerConfig{Addr: mr.Addr()})
	require.NoError(t, err)
	require.NoError(t, producer.Start(context.Background()))
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = producer.Shutdown(ctx)
	}()

	ctx := context.Background()
	require.NoError(t, producer.Produce(ctx, "orders", []byte("a")))
	require.NoError(t, producer.ProduceBatch(ctx, "batch-q", [][]byte{[]byte("b"), []byte("c")}))

	rm := collectProducerMetrics(t, reader)
	if got := topicSum(t, rm, "redis.producer.messages", "orders"); got != 1 {
		t.Errorf("orders 计数 = %d, want 1", got)
	}
	if got := topicSum(t, rm, "redis.producer.messages", "batch-q"); got != 2 {
		t.Errorf("batch-q 计数 = %d, want 2", got)
	}
}

func TestProducer_ErrorTopicMetrics(t *testing.T) {
	reader := newProducerReader(t)
	mr := miniredis.RunT(t)

	producer, err := NewProducer(ProducerConfig{Addr: mr.Addr()})
	require.NoError(t, err)
	require.NoError(t, producer.Start(context.Background()))
	mr.Close() // 连接目标消失，触发发布失败

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err = producer.Produce(ctx, "orders", []byte("a"))
	require.Error(t, err)

	rm := collectProducerMetrics(t, reader)
	if got := topicSum(t, rm, "redis.producer.errors", "orders"); got != 1 {
		t.Errorf("orders 错误计数 = %d, want 1", got)
	}
}
