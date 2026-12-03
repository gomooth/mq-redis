package redis

import (
	"context"
	"fmt"

	"github.com/gomooth/mq-redis/internal"
	"github.com/gomooth/mq/consume"
	"github.com/redis/go-redis/v9"
)

// redisFetcher 实现 consume.Fetcher 接口，从 Redis 队列拉取消息。
// 空队列时脚本返回 nil，等待由消费循环的空轮询（EmptySleep）承担。
type redisFetcher struct {
	client    *redis.Client
	queueKey  string
	backupKey string
}

func newRedisFetcher(client *redis.Client, queueKey string) *redisFetcher {
	return &redisFetcher{
		client:    client,
		queueKey:  queueKey,
		backupKey: fmt.Sprintf("%s_backup", queueKey),
	}
}

// Fetch 从 Redis 队列拉取一条消息
func (f *redisFetcher) Fetch(ctx context.Context) consume.FetchResult {
	val, err := internal.PopScript.Run(ctx, f.client, []string{f.queueKey, f.backupKey}).Text()
	if err != nil {
		// Redis NIL 表示队列为空
		if err == redis.Nil {
			return consume.FetchResult{Empty: true}
		}
		// 上下文取消
		if ctx.Err() != nil {
			return consume.FetchResult{Empty: true}
		}
		return consume.FetchResult{Err: err}
	}
	if val == "" {
		return consume.FetchResult{Empty: true}
	}
	return consume.FetchResult{Data: val}
}

// Ack 消费完成通知：从 backup 列表移除该消息（LREM 按值删除一个）。
// 消费完成判定由通用消费循环给出（处理成功，或重试耗尽且已安置）；
// 移除失败时消息留在 backup 将重投，符合 at-least-once。
func (f *redisFetcher) Ack(ctx context.Context, data string) error {
	return f.client.LRem(ctx, f.backupKey, 1, data).Err()
}

var _ consume.Acker = (*redisFetcher)(nil)
