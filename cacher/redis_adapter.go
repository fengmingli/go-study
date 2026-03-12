package cacher

import (
	"context"
	"time"

	"github.com/go-redis/redis/v8"
)

// --- go-redis 适配器，将 redis.Cmdable 适配到 RedisOperator 接口 ---

// goRedisIntCmd 适配 *redis.IntCmd → IntCmd。
type goRedisIntCmd struct {
	cmd *redis.IntCmd
}

func (c *goRedisIntCmd) Result() (int64, error) { return c.cmd.Result() }

// goRedisStringStringMapCmd 适配 *redis.StringStringMapCmd → StringStringMapCmd。
type goRedisStringStringMapCmd struct {
	cmd *redis.StringStringMapCmd
}

func (c *goRedisStringStringMapCmd) Result() (map[string]string, error) { return c.cmd.Result() }

// goRedisBoolCmd 适配 *redis.BoolCmd → IntCmd（Expire 返回 BoolCmd）。
type goRedisBoolCmd struct {
	cmd *redis.BoolCmd
}

func (c *goRedisBoolCmd) Result() (int64, error) {
	ok, err := c.cmd.Result()
	if ok {
		return 1, err
	}
	return 0, err
}

// goRedisPipeline 适配 redis.Pipeliner → Pipeline。
type goRedisPipeline struct {
	pipe redis.Pipeliner
}

func (p *goRedisPipeline) SAdd(ctx context.Context, key string, members ...interface{}) IntCmd {
	return &goRedisIntCmd{cmd: p.pipe.SAdd(ctx, key, members...)}
}

func (p *goRedisPipeline) Del(ctx context.Context, keys ...string) IntCmd {
	return &goRedisIntCmd{cmd: p.pipe.Del(ctx, keys...)}
}

func (p *goRedisPipeline) HSet(ctx context.Context, key string, values ...interface{}) IntCmd {
	return &goRedisIntCmd{cmd: p.pipe.HSet(ctx, key, values...)}
}

func (p *goRedisPipeline) HLen(ctx context.Context, key string) IntCmd {
	return &goRedisIntCmd{cmd: p.pipe.HLen(ctx, key)}
}

func (p *goRedisPipeline) HGetAll(ctx context.Context, key string) StringStringMapCmd {
	return &goRedisStringStringMapCmd{cmd: p.pipe.HGetAll(ctx, key)}
}

func (p *goRedisPipeline) Expire(ctx context.Context, key string, expiration time.Duration) IntCmd {
	return &goRedisBoolCmd{cmd: p.pipe.Expire(ctx, key, expiration)}
}

func (p *goRedisPipeline) Exec(ctx context.Context) error {
	_, err := p.pipe.Exec(ctx)
	return err
}

// GoRedisOperator 将 redis.Cmdable 适配为 RedisOperator。
type GoRedisOperator struct {
	client redis.Cmdable
}

// NewGoRedisOperator 创建适配器实例。
func NewGoRedisOperator(client redis.Cmdable) *GoRedisOperator {
	return &GoRedisOperator{client: client}
}

func (o *GoRedisOperator) SMembers(ctx context.Context, key string) ([]string, error) {
	return o.client.SMembers(ctx, key).Result()
}

func (o *GoRedisOperator) TxPipeline() Pipeline {
	return &goRedisPipeline{pipe: o.client.TxPipeline()}
}

func (o *GoRedisOperator) Pipeline() Pipeline {
	return &goRedisPipeline{pipe: o.client.Pipeline()}
}
