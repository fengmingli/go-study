//go:build integration

package cacher

import (
	"context"
	"crypto/md5"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/go-redis/redis/v8"
)

func setupBenchRedis(t *testing.T) (*RedisRangeCheckSumStore, *redis.Client) {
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
		t.Fatalf("connect redis failed: %v", err)
	}
	operator := NewGoRedisOperator(client)
	return NewRedisRangeCheckSumStore(operator), client
}

// generateBenchData 生成 rangeCount 个 range，每个 range 包含 hashPerRange 个 singleCheckSum。
func generateBenchData(rangeCount, hashPerRange int) (RangeKey, []RangeCheckSum) {
	key := RangeKey{
		SubJobId:     "bench_perf_test_subjob_001",
		DatasourceId: "999",
		TableName:    "bench_table",
	}

	ranges := make([]RangeCheckSum, 0, rangeCount)
	for i := 0; i < rangeCount; i++ {
		startId := i * hashPerRange
		endId := startId + hashPerRange - 1
		rv := RangeValue{
			RangeStartId: fmt.Sprintf("%d", startId),
			RangeEndId:   fmt.Sprintf("%d", endId),
		}

		list := make([]SingleCheckSum, 0, hashPerRange)
		for j := 0; j < hashPerRange; j++ {
			recordKey := fmt.Sprintf("%d", startId+j)
			checkSum := fmt.Sprintf("%x", md5.Sum([]byte(recordKey)))
			list = append(list, SingleCheckSum{
				RecordUniqueKeyValues: recordKey,
				CheckSum:              checkSum,
				SubJobId:              key.SubJobId,
			})
		}

		ranges = append(ranges, RangeCheckSum{
			RangeValue:         rv,
			SingleCheckSumList: list,
		})
	}
	return key, ranges
}

// TestPerformance_300Ranges_512HashKeys 性能测试: 300 个 range，每个 512 个 hashKey
// 总计: 300 * 512 = 153,600 条记录
func TestPerformance_300Ranges_512HashKeys(t *testing.T) {
	store, client := setupBenchRedis(t)
	defer client.Close()

	ctx := context.Background()

	const rangeCount = 300
	const hashPerRange = 512
	totalRecords := rangeCount * hashPerRange

	t.Logf("========== Performance Test ==========")
	t.Logf("Ranges: %d, HashKeys per Range: %d, Total Records: %d", rangeCount, hashPerRange, totalRecords)
	t.Logf("======================================")

	key, ranges := generateBenchData(rangeCount, hashPerRange)

	// 清理旧数据
	_ = store.DeleteRangeCheckSum(ctx, key)

	// === 1. SaveRangeCheckSum ===
	start := time.Now()
	if err := store.SaveRangeCheckSum(ctx, key, ranges, 1*time.Hour); err != nil {
		t.Fatalf("SaveRangeCheckSum: %v", err)
	}
	saveDur := time.Since(start)
	t.Logf("[Save]     %d records => %v  (%.0f records/s)",
		totalRecords, saveDur, float64(totalRecords)/saveDur.Seconds())

	// === 2. GetRangeCheckSumCount ===
	start = time.Now()
	count, err := store.GetRangeCheckSumCount(ctx, key)
	if err != nil {
		t.Fatalf("GetRangeCheckSumCount: %v", err)
	}
	countDur := time.Since(start)
	if count != int64(totalRecords) {
		t.Fatalf("count mismatch: expected %d, got %d", totalRecords, count)
	}
	t.Logf("[Count]    %d records => %v", count, countDur)

	// === 3. GetAllRangeCheckSumDetails ===
	start = time.Now()
	details, err := store.GetAllRangeCheckSumDetails(ctx, key)
	if err != nil {
		t.Fatalf("GetAllRangeCheckSumDetails: %v", err)
	}
	detailsDur := time.Since(start)
	var detailTotal int
	for _, list := range details {
		detailTotal += len(list)
	}
	if detailTotal != totalRecords {
		t.Fatalf("details count mismatch: expected %d, got %d", totalRecords, detailTotal)
	}
	t.Logf("[Details]  %d records => %v  (%.0f records/s)",
		detailTotal, detailsDur, float64(detailTotal)/detailsDur.Seconds())

	// === 4. DeleteRangeCheckSum ===
	start = time.Now()
	if err := store.DeleteRangeCheckSum(ctx, key); err != nil {
		t.Fatalf("DeleteRangeCheckSum: %v", err)
	}
	deleteDur := time.Since(start)

	// 验证删除干净
	countAfter, _ := store.GetRangeCheckSumCount(ctx, key)
	if countAfter != 0 {
		t.Fatalf("expected 0 after delete, got %d", countAfter)
	}
	t.Logf("[Delete]   %d keys   => %v", rangeCount+1, deleteDur)

	// === Summary ===
	t.Logf("======================================")
	t.Logf("Summary (300 ranges x 512 hashKeys = %d records):", totalRecords)
	t.Logf("  Save:    %v", saveDur)
	t.Logf("  Count:   %v", countDur)
	t.Logf("  Details: %v", detailsDur)
	t.Logf("  Delete:  %v", deleteDur)
	t.Logf("  Total:   %v", saveDur+countDur+detailsDur+deleteDur)
	t.Logf("======================================")

	fmt.Println("--- Performance test completed ---")
}
