package internal

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// scriptBlockedCommands Redis Lua 脚本内禁用的阻塞命令族。
// 真 Redis 执行到这些命令报错 "This Redis command is not allowed from
// scripts"（整个消费链路在真服务上拉不到任何消息）；miniredis 的脚本
// 模拟层不执行该白名单，单测会假绿——守护测试以源码扫描兜底。
var scriptBlockedCommands = []string{"BLMOVE", "BRPOPLPUSH", "BLPOP", "BRPOP", "BLMPOP"}

// TestPopScriptContainsNoBlockingCommand PopScript 不得使用脚本内禁用的
// 阻塞命令（空队列等待由消费循环的空轮询承担，脚本内原子性不容阻塞）。
func TestPopScriptContainsNoBlockingCommand(t *testing.T) {
	for _, cmd := range scriptBlockedCommands {
		assert.NotContains(t, PopScriptSrc, cmd,
			"脚本含真 Redis 拒绝执行的阻塞命令 %s（miniredis 测不出，真服务上消费链路全断）", cmd)
	}
}

// TestPopScriptPopAndBackup 拉取语义：主队列消息原子转入 backup 并返回；
// backup 非空时非破坏性轮转读取（重投后消息仍留 backup，直到消费完成
// 被 LREM 移除——at-least-once 关键路径，破坏性弹出即消息丢失）。
func TestPopScriptPopAndBackup(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	ctx := context.Background()

	// 主队列一条 → 取出且入 backup
	require.NoError(t, client.LPush(ctx, "main", "m1").Err())
	val, err := PopScript.Run(ctx, client, []string{"main", "backup"}).Text()
	require.NoError(t, err)
	assert.Equal(t, "m1", val)
	backupLen, err := client.LLen(ctx, "backup").Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), backupLen, "拉取后消息应留在 backup")

	// backup 非空 → 轮转取同一条，且消息仍留在 backup（非破坏）
	val, err = PopScript.Run(ctx, client, []string{"main", "backup"}).Text()
	require.NoError(t, err)
	assert.Equal(t, "m1", val)
	backupLen, err = client.LLen(ctx, "backup").Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), backupLen, "重投读取不得移除消息（消费未完成）")

	// backup 多条时轮转不改变列表成员（取右端最新 m2，长度不变）
	require.NoError(t, client.RPush(ctx, "backup", "m2").Err())
	val, err = PopScript.Run(ctx, client, []string{"main", "backup"}).Text()
	require.NoError(t, err)
	assert.Equal(t, "m2", val)
	backupLen, err = client.LLen(ctx, "backup").Result()
	require.NoError(t, err)
	assert.Equal(t, int64(2), backupLen, "轮转读取保持列表长度不变")

	// 清空后空队列 → redis nil（Empty 信号）
	client.Del(ctx, "backup")
	_, err = PopScript.Run(ctx, client, []string{"main", "backup"}).Text()
	assert.ErrorIs(t, err, redis.Nil, "空队列应返回 redis nil")
}
