//go:build integration

package cacher

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/go-redis/redis/v8"
)

func setupRealRedis(t *testing.T) (*RedisRangeCheckSumStore, *redis.Client) {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	password := os.Getenv("REDIS_PASSWORD")
	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       0,
	})
	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("connect redis localhost:6379 failed: %v", err)
	}
	operator := NewGoRedisOperator(client)
	return NewRedisRangeCheckSumStore(operator), client
}

func TestIntegration_RealRedis_FullFlow(t *testing.T) {
	store, client := setupRealRedis(t)
	defer client.Close()

	ctx := context.Background()
	key, ranges := parseDocsJSON(t, docsJSON)
	sk := setKey(key)

	// --- 清理旧数据 ---
	_ = store.DeleteRangeCheckSum(ctx, key)

	// === 1. 事务写入 (TTL=1h) ===
	ttl := 1 * time.Hour
	if err := store.SaveRangeCheckSum(ctx, key, ranges, ttl); err != nil {
		t.Fatalf("SaveRangeCheckSum: %v", err)
	}
	t.Log("=== 1. SaveRangeCheckSum OK ===")

	// --- 打印 Set Key ---
	t.Logf("Set Key: %s", sk)

	// --- 通过 Redis 原生命令查看 Set 成员 ---
	members, err := client.SMembers(ctx, sk).Result()
	if err != nil {
		t.Fatalf("SMembers: %v", err)
	}
	sort.Strings(members)
	t.Logf("Set Members (%d):", len(members))
	for i, m := range members {
		t.Logf("  [%d] %s", i, m)
	}

	// --- 查看 Set TTL ---
	setTTL, _ := client.TTL(ctx, sk).Result()
	t.Logf("Set TTL: %v", setTTL)

	// --- 打印每个 Hash 的具体内容 ---
	t.Log("")
	for _, m := range members {
		rv, _ := parseSetMember(m)
		hk := hashKey(key, rv)

		hLen, _ := client.HLen(ctx, hk).Result()
		hTTL, _ := client.TTL(ctx, hk).Result()
		t.Logf("Hash Key: %s (fields=%d, TTL=%v)", hk, hLen, hTTL)

		fields, _ := client.HGetAll(ctx, hk).Result()
		// 按 field 排序输出
		fieldKeys := make([]string, 0, len(fields))
		for f := range fields {
			fieldKeys = append(fieldKeys, f)
		}
		sort.Strings(fieldKeys)

		for _, f := range fieldKeys {
			raw := fields[f]
			var hv hashValue
			_ = json.Unmarshal([]byte(raw), &hv)
			t.Logf("  field=%-12s  checkSum=%s  subJobId=%s", f, hv.CheckSum, hv.SubJobId)
		}
		t.Log("")
	}

	// === 2. GetRangeCheckSumCount ===
	count, err := store.GetRangeCheckSumCount(ctx, key)
	if err != nil {
		t.Fatalf("GetRangeCheckSumCount: %v", err)
	}
	t.Logf("=== 2. GetRangeCheckSumCount = %d ===", count)

	// === 3. GetAllRangeCheckSumDetails ===
	details, err := store.GetAllRangeCheckSumDetails(ctx, key)
	if err != nil {
		t.Fatalf("GetAllRangeCheckSumDetails: %v", err)
	}
	t.Log("=== 3. GetAllRangeCheckSumDetails ===")
	for rv, list := range details {
		t.Logf("Range [%s, %s] -> %d records", rv.RangeStartId, rv.RangeEndId, len(list))
		sort.Slice(list, func(i, j int) bool {
			return list[i].RecordUniqueKeyValues < list[j].RecordUniqueKeyValues
		})
		for _, sc := range list {
			t.Logf("  key=%-12s  checkSum=%s  subJobId=%s",
				sc.RecordUniqueKeyValues, sc.CheckSum, sc.SubJobId)
		}
	}

	// === 4. 验证数据完整性 ===
	var expectedTotal int
	for _, r := range ranges {
		expectedTotal += len(r.SingleCheckSumList)
	}
	if count != int64(expectedTotal) {
		t.Errorf("count mismatch: expected %d, got %d", expectedTotal, count)
	} else {
		t.Logf("=== 4. Data integrity OK: count=%d matches expected=%d ===", count, expectedTotal)
	}

	// === 5. 保留数据，不删除 ===
	t.Logf("=== 5. Data preserved in Redis, TTL=%v ===", ttl)

	fmt.Println("--- Integration test completed successfully ---")
}
