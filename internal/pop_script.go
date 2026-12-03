package internal

import "github.com/redis/go-redis/v9"

// PopScriptSrc 原子性 Pop 脚本源码：先从 backup 列表轮转读取，backup 为空
// 则从主队列取并写入 backup。
// 两个要点：
//  1. 脚本内不得使用 BLMOVE 等阻塞命令——真 Redis 拒绝在脚本中执行阻塞
//     命令（Lua 脚本执行期间服务器整体原子，等待语义不可实现）；空队列
//     的等待由消费循环的空轮询承担。
//  2. backup 读取必须非破坏（LMOVE backup→backup 右端轮转）：消息在消费
//     完成（LREM 移除）前始终留在 backup，安置失败或处理中崩溃后可再次
//     投递——这是 at-least-once 的关键路径；破坏性弹出会让消息只存在于
//     进程内存，二次故障即静默丢失。
const PopScriptSrc = `
local backup_key = KEYS[2]
local main_key = KEYS[1]

-- 先从 backup 非破坏性轮转读取（弹出右端再压回右端，值仍在列表中）
local bak = redis.call('LMOVE', backup_key, backup_key, 'RIGHT', 'RIGHT')
if bak then
    return bak
end

-- backup 为空，从主队列原子取并写入 backup
-- LMOVE source destination LEFT RIGHT 等价于 RPOPLPUSH source destination
local result = redis.call('LMOVE', main_key, backup_key, 'LEFT', 'RIGHT')
return result
`

// PopScript 原子性 Pop 脚本实例。
var PopScript = redis.NewScript(PopScriptSrc)
