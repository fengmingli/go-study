package cacher

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

const (
	keyPrefix  = "RANGE_MD5"
	DefaultTTL = 24 * time.Hour
)

// --- Redis 操作抽象接口 ---

// IntCmd 表示返回 int64 的 Redis 命令结果。
type IntCmd interface {
	Result() (int64, error)
}

// StringStringMapCmd 表示返回 map[string]string 的 Redis 命令结果。
type StringStringMapCmd interface {
	Result() (map[string]string, error)
}

// Pipeline 抽象 Redis Pipeline 操作。
type Pipeline interface {
	SAdd(ctx context.Context, key string, members ...interface{}) IntCmd
	Del(ctx context.Context, keys ...string) IntCmd
	HSet(ctx context.Context, key string, values ...interface{}) IntCmd
	HLen(ctx context.Context, key string) IntCmd
	HGetAll(ctx context.Context, key string) StringStringMapCmd
	Expire(ctx context.Context, key string, expiration time.Duration) IntCmd
	Exec(ctx context.Context) error
}

// RedisOperator 抽象所有需要的 Redis 操作，解耦具体 Redis 客户端依赖。
type RedisOperator interface {
	SMembers(ctx context.Context, key string) ([]string, error)
	TxPipeline() Pipeline
	Pipeline() Pipeline
}

// --- 数据结构 ---

// RangeKey 标识一组 range 数据的归属。
type RangeKey struct {
	SubJobId     string
	DatasourceId string
	TableName    string
}

// RangeValue 表示一个 range 的起止 ID。
type RangeValue struct {
	RangeStartId string
	RangeEndId   string
}

// SingleCheckSum 表示单条校验记录。
type SingleCheckSum struct {
	RecordUniqueKeyValues string `json:"recordUniqueKeyValues"`
	CheckSum              string `json:"checkSum"`
	SubJobId              string `json:"subJobId"`
}

// hashValue 是存入 Redis Hash Value 的 JSON 结构。
type hashValue struct {
	CheckSum string `json:"checkSum"`
	SubJobId string `json:"subJobId"`
}

// RangeCheckSum 将一个 range 和其下所有 singleCheckSum 关联在一起。
type RangeCheckSum struct {
	RangeValue         RangeValue
	SingleCheckSumList []SingleCheckSum
}

// --- Store 接口 ---

// RangeCheckSumStore 定义 range checksum 数据的存储接口。
type RangeCheckSumStore interface {
	// SaveRangeCheckSum 事务写入多个 range 的 checksum 数据。
	// ttl 为可选过期时间，不传则默认 24h。
	SaveRangeCheckSum(ctx context.Context, key RangeKey, ranges []RangeCheckSum, ttl ...time.Duration) error

	// GetRangeCheckSumCount 返回 set key 下所有 hash 的总记录数。
	GetRangeCheckSumCount(ctx context.Context, key RangeKey) (int64, error)

	// GetAllRangeCheckSumDetails 返回 set key 下所有 hash 的完整明细。
	GetAllRangeCheckSumDetails(ctx context.Context, key RangeKey) (map[RangeValue][]SingleCheckSum, error)

	// DeleteRangeCheckSum 删除指定 RangeKey 下的 Set 及其关联的所有 Hash。
	DeleteRangeCheckSum(ctx context.Context, key RangeKey) error
}

// --- Redis 实现 ---

// RedisRangeCheckSumStore 是 RangeCheckSumStore 的 Redis 实现。
type RedisRangeCheckSumStore struct {
	operator RedisOperator
}

// NewRedisRangeCheckSumStore 创建实例。
func NewRedisRangeCheckSumStore(operator RedisOperator) *RedisRangeCheckSumStore {
	return &RedisRangeCheckSumStore{operator: operator}
}

// setKey 生成 Set 的 Redis Key。
func setKey(k RangeKey) string {
	return fmt.Sprintf("%s:%s:%s:%s", keyPrefix, k.SubJobId, k.DatasourceId, k.TableName)
}

// hashKey 生成 Hash 的 Redis Key。
func hashKey(k RangeKey, rv RangeValue) string {
	return fmt.Sprintf("%s:%s,%s", setKey(k), rv.RangeStartId, rv.RangeEndId)
}

// setMember 生成 Set 的 member 值。
func setMember(rv RangeValue) string {
	return fmt.Sprintf("%s,%s", rv.RangeStartId, rv.RangeEndId)
}

// parseSetMember 从 Set member 解析回 RangeValue。
func parseSetMember(member string) (RangeValue, error) {
	parts := strings.SplitN(member, ",", 2)
	if len(parts) != 2 {
		return RangeValue{}, fmt.Errorf("invalid set member format: %s", member)
	}
	return RangeValue{RangeStartId: parts[0], RangeEndId: parts[1]}, nil
}

// resolveTTL 解析可变参数 TTL，不传则返回 DefaultTTL。
func resolveTTL(ttl []time.Duration) time.Duration {
	if len(ttl) > 0 && ttl[0] > 0 {
		return ttl[0]
	}
	return DefaultTTL
}

// SaveRangeCheckSum 使用 TxPipeline (MULTI/EXEC) 原子写入所有数据并设置过期时间。
func (s *RedisRangeCheckSumStore) SaveRangeCheckSum(ctx context.Context, key RangeKey, ranges []RangeCheckSum, ttl ...time.Duration) error {
	if len(ranges) == 0 {
		return nil
	}

	expiration := resolveTTL(ttl)
	sk := setKey(key)
	pipe := s.operator.TxPipeline()

	for _, r := range ranges {
		pipe.SAdd(ctx, sk, setMember(r.RangeValue))

		hk := hashKey(key, r.RangeValue)
		for _, sc := range r.SingleCheckSumList {
			v, err := json.Marshal(hashValue{
				CheckSum: sc.CheckSum,
				SubJobId: sc.SubJobId,
			})
			if err != nil {
				return fmt.Errorf("marshal hash value: %w", err)
			}
			pipe.HSet(ctx, hk, sc.RecordUniqueKeyValues, v)
		}
		pipe.Expire(ctx, hk, expiration)
	}
	pipe.Expire(ctx, sk, expiration)

	return pipe.Exec(ctx)
}

// GetRangeCheckSumCount 先取 Set 所有 member，再用 Pipeline 批量 HLEN 汇总。
func (s *RedisRangeCheckSumStore) GetRangeCheckSumCount(ctx context.Context, key RangeKey) (int64, error) {
	sk := setKey(key)
	members, err := s.operator.SMembers(ctx, sk)
	if err != nil {
		return 0, fmt.Errorf("smembers %s: %w", sk, err)
	}
	if len(members) == 0 {
		return 0, nil
	}

	pipe := s.operator.Pipeline()
	cmds := make([]IntCmd, 0, len(members))
	for _, m := range members {
		rv, pErr := parseSetMember(m)
		if pErr != nil {
			return 0, pErr
		}
		cmds = append(cmds, pipe.HLen(ctx, hashKey(key, rv)))
	}
	if err = pipe.Exec(ctx); err != nil {
		return 0, fmt.Errorf("pipeline hlen exec: %w", err)
	}

	var total int64
	for _, cmd := range cmds {
		n, cErr := cmd.Result()
		if cErr != nil {
			return 0, fmt.Errorf("hlen result: %w", cErr)
		}
		total += n
	}
	return total, nil
}

// GetAllRangeCheckSumDetails 先取 Set 所有 member，再用 Pipeline 批量 HGETALL 获取明细。
func (s *RedisRangeCheckSumStore) GetAllRangeCheckSumDetails(ctx context.Context, key RangeKey) (map[RangeValue][]SingleCheckSum, error) {
	sk := setKey(key)
	members, err := s.operator.SMembers(ctx, sk)
	if err != nil {
		return nil, fmt.Errorf("smembers %s: %w", sk, err)
	}
	if len(members) == 0 {
		return nil, nil
	}

	rangeValues := make([]RangeValue, 0, len(members))
	pipe := s.operator.Pipeline()
	cmds := make([]StringStringMapCmd, 0, len(members))
	for _, m := range members {
		rv, pErr := parseSetMember(m)
		if pErr != nil {
			return nil, pErr
		}
		rangeValues = append(rangeValues, rv)
		cmds = append(cmds, pipe.HGetAll(ctx, hashKey(key, rv)))
	}
	if err = pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("pipeline hgetall exec: %w", err)
	}

	result := make(map[RangeValue][]SingleCheckSum, len(members))
	for i, cmd := range cmds {
		fields, cErr := cmd.Result()
		if cErr != nil {
			return nil, fmt.Errorf("hgetall result: %w", cErr)
		}
		rv := rangeValues[i]
		list := make([]SingleCheckSum, 0, len(fields))
		for field, raw := range fields {
			var hv hashValue
			if jErr := json.Unmarshal([]byte(raw), &hv); jErr != nil {
				return nil, fmt.Errorf("unmarshal hash value for field %s: %w", field, jErr)
			}
			list = append(list, SingleCheckSum{
				RecordUniqueKeyValues: field,
				CheckSum:              hv.CheckSum,
				SubJobId:              hv.SubJobId,
			})
		}
		result[rv] = list
	}
	return result, nil
}

// DeleteRangeCheckSum 删除指定 RangeKey 下的 Set 及其关联的所有 Hash。
func (s *RedisRangeCheckSumStore) DeleteRangeCheckSum(ctx context.Context, key RangeKey) error {
	sk := setKey(key)
	members, err := s.operator.SMembers(ctx, sk)
	if err != nil {
		return fmt.Errorf("smembers %s: %w", sk, err)
	}
	if len(members) == 0 {
		return nil
	}

	pipe := s.operator.TxPipeline()
	for _, m := range members {
		rv, pErr := parseSetMember(m)
		if pErr != nil {
			return pErr
		}
		pipe.Del(ctx, hashKey(key, rv))
	}
	pipe.Del(ctx, sk)

	return pipe.Exec(ctx)
}
