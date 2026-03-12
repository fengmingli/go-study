package cacher

import (
	"context"
	"encoding/json"
	"sort"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
)

func setupTestStore(t *testing.T) (*RedisRangeCheckSumStore, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis: %v", err)
	}
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	operator := NewGoRedisOperator(client)
	return NewRedisRangeCheckSumStore(operator), mr
}

func testRangeKey() RangeKey {
	return RangeKey{
		SubJobId:     "6c97bc5b31b846b9aba9a99936bc6576",
		DatasourceId: "185",
		TableName:    "position_o_c",
	}
}

func testRangeCheckSums() []RangeCheckSum {
	return []RangeCheckSum{
		{
			RangeValue: RangeValue{RangeStartId: "19682795", RangeEndId: "19808572"},
			SingleCheckSumList: []SingleCheckSum{
				{RecordUniqueKeyValues: "19793717", CheckSum: "e1d36cec4c195fd36e253da339eca74c", SubJobId: "6c97bc5b31b846b9aba9a99936bc6576"},
				{RecordUniqueKeyValues: "19793773", CheckSum: "b69a46ee4d4c61d8893a76d520cb502d", SubJobId: "6c97bc5b31b846b9aba9a99936bc6576"},
				{RecordUniqueKeyValues: "19793774", CheckSum: "6016210211c34294663e11ba8619f02f", SubJobId: "6c97bc5b31b846b9aba9a99936bc6576"},
			},
		},
		{
			RangeValue: RangeValue{RangeStartId: "19808573", RangeEndId: "19900000"},
			SingleCheckSumList: []SingleCheckSum{
				{RecordUniqueKeyValues: "19850001", CheckSum: "aabbccdd11223344", SubJobId: "6c97bc5b31b846b9aba9a99936bc6576"},
				{RecordUniqueKeyValues: "19850002", CheckSum: "eeff00112233aabb", SubJobId: "6c97bc5b31b846b9aba9a99936bc6576"},
			},
		},
	}
}

func TestSaveRangeCheckSum(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key := testRangeKey()
	ranges := testRangeCheckSums()

	if err := store.SaveRangeCheckSum(ctx, key, ranges); err != nil {
		t.Fatalf("SaveRangeCheckSum: %v", err)
	}

	// 验证 Set 中有 2 个 member
	sk := setKey(key)
	members, err := mr.Members(sk)
	if err != nil {
		t.Fatalf("get set members: %v", err)
	}
	if len(members) != 2 {
		t.Fatalf("expected 2 set members, got %d", len(members))
	}

	// 验证第一个 Hash 有 3 条记录
	hk1 := hashKey(key, ranges[0].RangeValue)
	keys, err := mr.HKeys(hk1)
	if err != nil {
		t.Fatalf("hkeys: %v", err)
	}
	if len(keys) != 3 {
		t.Fatalf("expected 3 hash fields in range1, got %d", len(keys))
	}

	// 验证第二个 Hash 有 2 条记录
	hk2 := hashKey(key, ranges[1].RangeValue)
	keys2, err := mr.HKeys(hk2)
	if err != nil {
		t.Fatalf("hkeys: %v", err)
	}
	if len(keys2) != 2 {
		t.Fatalf("expected 2 hash fields in range2, got %d", len(keys2))
	}
}

func TestSaveRangeCheckSum_EmptyInput(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key := testRangeKey()

	if err := store.SaveRangeCheckSum(ctx, key, nil); err != nil {
		t.Fatalf("SaveRangeCheckSum with nil: %v", err)
	}
	if err := store.SaveRangeCheckSum(ctx, key, []RangeCheckSum{}); err != nil {
		t.Fatalf("SaveRangeCheckSum with empty slice: %v", err)
	}
}

func TestGetRangeCheckSumCount(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key := testRangeKey()
	ranges := testRangeCheckSums()

	if err := store.SaveRangeCheckSum(ctx, key, ranges); err != nil {
		t.Fatalf("SaveRangeCheckSum: %v", err)
	}

	count, err := store.GetRangeCheckSumCount(ctx, key)
	if err != nil {
		t.Fatalf("GetRangeCheckSumCount: %v", err)
	}
	// 3 + 2 = 5
	if count != 5 {
		t.Fatalf("expected count 5, got %d", count)
	}
}

func TestGetRangeCheckSumCount_Empty(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key := testRangeKey()

	count, err := store.GetRangeCheckSumCount(ctx, key)
	if err != nil {
		t.Fatalf("GetRangeCheckSumCount: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected count 0, got %d", count)
	}
}

func TestGetAllRangeCheckSumDetails(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key := testRangeKey()
	ranges := testRangeCheckSums()

	if err := store.SaveRangeCheckSum(ctx, key, ranges); err != nil {
		t.Fatalf("SaveRangeCheckSum: %v", err)
	}

	details, err := store.GetAllRangeCheckSumDetails(ctx, key)
	if err != nil {
		t.Fatalf("GetAllRangeCheckSumDetails: %v", err)
	}

	if len(details) != 2 {
		t.Fatalf("expected 2 range entries, got %d", len(details))
	}

	// 验证第一个 range 的明细
	rv1 := ranges[0].RangeValue
	list1, ok := details[rv1]
	if !ok {
		t.Fatalf("missing range %+v in details", rv1)
	}
	if len(list1) != 3 {
		t.Fatalf("expected 3 records in range1, got %d", len(list1))
	}

	// 按 RecordUniqueKeyValues 排序后验证内容
	sort.Slice(list1, func(i, j int) bool {
		return list1[i].RecordUniqueKeyValues < list1[j].RecordUniqueKeyValues
	})
	if list1[0].RecordUniqueKeyValues != "19793717" {
		t.Errorf("expected first record 19793717, got %s", list1[0].RecordUniqueKeyValues)
	}
	if list1[0].CheckSum != "e1d36cec4c195fd36e253da339eca74c" {
		t.Errorf("checksum mismatch: got %s", list1[0].CheckSum)
	}
	if list1[0].SubJobId != "6c97bc5b31b846b9aba9a99936bc6576" {
		t.Errorf("subJobId mismatch: got %s", list1[0].SubJobId)
	}

	// 验证第二个 range 的明细
	rv2 := ranges[1].RangeValue
	list2, ok := details[rv2]
	if !ok {
		t.Fatalf("missing range %+v in details", rv2)
	}
	if len(list2) != 2 {
		t.Fatalf("expected 2 records in range2, got %d", len(list2))
	}
}

func TestGetAllRangeCheckSumDetails_Empty(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key := testRangeKey()

	details, err := store.GetAllRangeCheckSumDetails(ctx, key)
	if err != nil {
		t.Fatalf("GetAllRangeCheckSumDetails: %v", err)
	}
	if details != nil {
		t.Fatalf("expected nil, got %+v", details)
	}
}

func TestRoundTrip_DataIntegrity(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key := testRangeKey()
	ranges := testRangeCheckSums()

	if err := store.SaveRangeCheckSum(ctx, key, ranges); err != nil {
		t.Fatalf("SaveRangeCheckSum: %v", err)
	}

	// 计数
	count, err := store.GetRangeCheckSumCount(ctx, key)
	if err != nil {
		t.Fatalf("GetRangeCheckSumCount: %v", err)
	}

	// 明细总数应与计数一致
	details, err := store.GetAllRangeCheckSumDetails(ctx, key)
	if err != nil {
		t.Fatalf("GetAllRangeCheckSumDetails: %v", err)
	}
	var detailCount int
	for _, list := range details {
		detailCount += len(list)
	}
	if int64(detailCount) != count {
		t.Fatalf("count mismatch: GetRangeCheckSumCount=%d, details total=%d", count, detailCount)
	}

	// 验证所有原始数据都能在明细中找到
	for _, r := range ranges {
		list, ok := details[r.RangeValue]
		if !ok {
			t.Fatalf("missing range %+v", r.RangeValue)
		}
		lookup := make(map[string]SingleCheckSum, len(list))
		for _, sc := range list {
			lookup[sc.RecordUniqueKeyValues] = sc
		}
		for _, expected := range r.SingleCheckSumList {
			got, exists := lookup[expected.RecordUniqueKeyValues]
			if !exists {
				t.Errorf("missing record %s in range %+v", expected.RecordUniqueKeyValues, r.RangeValue)
				continue
			}
			if got.CheckSum != expected.CheckSum {
				t.Errorf("checksum mismatch for %s: want %s, got %s", expected.RecordUniqueKeyValues, expected.CheckSum, got.CheckSum)
			}
			if got.SubJobId != expected.SubJobId {
				t.Errorf("subJobId mismatch for %s: want %s, got %s", expected.RecordUniqueKeyValues, expected.SubJobId, got.SubJobId)
			}
		}
	}
}

// --- TTL 测试 ---

func TestSaveRangeCheckSum_DefaultTTL(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key := testRangeKey()
	ranges := testRangeCheckSums()

	if err := store.SaveRangeCheckSum(ctx, key, ranges); err != nil {
		t.Fatalf("SaveRangeCheckSum: %v", err)
	}

	sk := setKey(key)
	ttl := mr.TTL(sk)
	if ttl != DefaultTTL {
		t.Fatalf("expected set TTL %v, got %v", DefaultTTL, ttl)
	}

	hk := hashKey(key, ranges[0].RangeValue)
	hTTL := mr.TTL(hk)
	if hTTL != DefaultTTL {
		t.Fatalf("expected hash TTL %v, got %v", DefaultTTL, hTTL)
	}
}

func TestSaveRangeCheckSum_CustomTTL(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key := testRangeKey()
	ranges := testRangeCheckSums()
	customTTL := 2 * time.Hour

	if err := store.SaveRangeCheckSum(ctx, key, ranges, customTTL); err != nil {
		t.Fatalf("SaveRangeCheckSum: %v", err)
	}

	sk := setKey(key)
	ttl := mr.TTL(sk)
	if ttl != customTTL {
		t.Fatalf("expected set TTL %v, got %v", customTTL, ttl)
	}

	hk := hashKey(key, ranges[0].RangeValue)
	hTTL := mr.TTL(hk)
	if hTTL != customTTL {
		t.Fatalf("expected hash TTL %v, got %v", customTTL, hTTL)
	}
}

// --- Delete 测试 ---

func TestDeleteRangeCheckSum(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key := testRangeKey()
	ranges := testRangeCheckSums()

	if err := store.SaveRangeCheckSum(ctx, key, ranges); err != nil {
		t.Fatalf("SaveRangeCheckSum: %v", err)
	}

	count, _ := store.GetRangeCheckSumCount(ctx, key)
	if count != 5 {
		t.Fatalf("expected count 5 before delete, got %d", count)
	}

	if err := store.DeleteRangeCheckSum(ctx, key); err != nil {
		t.Fatalf("DeleteRangeCheckSum: %v", err)
	}

	sk := setKey(key)
	if mr.Exists(sk) {
		t.Fatal("set key should not exist after delete")
	}
	for _, r := range ranges {
		hk := hashKey(key, r.RangeValue)
		if mr.Exists(hk) {
			t.Fatalf("hash key %s should not exist after delete", hk)
		}
	}

	count, err := store.GetRangeCheckSumCount(ctx, key)
	if err != nil {
		t.Fatalf("GetRangeCheckSumCount after delete: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected count 0 after delete, got %d", count)
	}
}

func TestDeleteRangeCheckSum_Empty(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key := testRangeKey()

	if err := store.DeleteRangeCheckSum(ctx, key); err != nil {
		t.Fatalf("DeleteRangeCheckSum on empty: %v", err)
	}
}

// --- 功能测试：基于 docs RANGE_MD5 JSON ---

const docsJSON = `{
    "checkSumType": "RANGE_MD5",
    "data": {
        "jobId": "2f4cf63aace44fe88bf93a5231bd78bf",
        "subJobId": "6c97bc5b31b846b9aba9a99936bc6576",
        "datasourceId": "185",
        "tableName": "position_o_c",
        "databaseName": "archive",
        "singleCheckSumTotalCount": 30,
        "rangeCheckSumList": [
            {
                "singleCheckSumCount": 30,
                "rangeValue": {
                    "fieldName": "id",
                    "rangeStartId": "19682795",
                    "rangeEndId": "19808572"
                },
                "singleCheckSumList": [
                    {"recordUniqueKeyValues": "19793717", "checkSum": "e1d36cec4c195fd36e253da339eca74c"},
                    {"recordUniqueKeyValues": "19793773", "checkSum": "b69a46ee4d4c61d8893a76d520cb502d"},
                    {"recordUniqueKeyValues": "19793774", "checkSum": "6016210211c34294663e11ba8619f02f"},
                    {"recordUniqueKeyValues": "19793775", "checkSum": "ddd1965d7e11ed594eb6227268b35339"},
                    {"recordUniqueKeyValues": "19793776", "checkSum": "2ef82a0c9759c37ca6baf49f7d8ddfdc"},
                    {"recordUniqueKeyValues": "19793777", "checkSum": "d916af50ff00e2735801364039b9cca0"},
                    {"recordUniqueKeyValues": "19793779", "checkSum": "a640882ff050d759d5726931d4ec6e66"},
                    {"recordUniqueKeyValues": "19793781", "checkSum": "9331763e13bea173abcd23937846e39b"},
                    {"recordUniqueKeyValues": "19793784", "checkSum": "d55219379fc2fd6b5f680ba6eb2e49c0"},
                    {"recordUniqueKeyValues": "19793785", "checkSum": "183c422ca84fddca78a73f6a15f3aa37"},
                    {"recordUniqueKeyValues": "19793787", "checkSum": "52573a0e659355d1c7b23882faaf9a61"},
                    {"recordUniqueKeyValues": "19793789", "checkSum": "10fb61f91dddaff87aca9cca93e0a75e"},
                    {"recordUniqueKeyValues": "19793790", "checkSum": "f48fa73780e761c5de1698d776230de7"},
                    {"recordUniqueKeyValues": "19793796", "checkSum": "e59eeb53d8aec7e30f19328805a9b1c7"},
                    {"recordUniqueKeyValues": "19793797", "checkSum": "d089b3ed865a6d4b3ef433f150f358a0"},
                    {"recordUniqueKeyValues": "19793830", "checkSum": "e560ec3a5ffcdc04b4b6cc8258bc250e"},
                    {"recordUniqueKeyValues": "19793831", "checkSum": "49e2d89d42b780d1f57eeff37ad8a325"},
                    {"recordUniqueKeyValues": "19793925", "checkSum": "82c619f36ef6180596abd6131975f669"},
                    {"recordUniqueKeyValues": "19793926", "checkSum": "db2d9ef6322ceca12b8b67b3dc38ad11"},
                    {"recordUniqueKeyValues": "19793927", "checkSum": "346adfdb88ad012b1646783181a3dd26"},
                    {"recordUniqueKeyValues": "19793929", "checkSum": "1a3910c397638cf1aed5df821810ef09"},
                    {"recordUniqueKeyValues": "19793943", "checkSum": "afcdd01032d2cc47ab2886d652d1fb8d"},
                    {"recordUniqueKeyValues": "19793944", "checkSum": "8b04a83256ca2b58e8b9d54ba664c4f8"},
                    {"recordUniqueKeyValues": "19793945", "checkSum": "653bfe77596695cadde3bc482d3674cf"},
                    {"recordUniqueKeyValues": "19793946", "checkSum": "80530c0f3e0883f52fa5d6899d243bdc"},
                    {"recordUniqueKeyValues": "19793947", "checkSum": "2c4822d40416fb0b1340839edd451c22"},
                    {"recordUniqueKeyValues": "19793948", "checkSum": "3dfe91d8f2b1d1da82e51cc314bcad78"},
                    {"recordUniqueKeyValues": "19793952", "checkSum": "fe9be4766f0768146adcf05b5992a5f6"},
                    {"recordUniqueKeyValues": "19793956", "checkSum": "28952147d2aca8fda63d882800a36e73"},
                    {"recordUniqueKeyValues": "19793957", "checkSum": "84dfab641715c5987c0e929f6765d4a6"}
                ]
            }
        ]
    }
}`

type docsPayload struct {
	CheckSumType string `json:"checkSumType"`
	Data         struct {
		SubJobId                 string `json:"subJobId"`
		DatasourceId             string `json:"datasourceId"`
		TableName                string `json:"tableName"`
		SingleCheckSumTotalCount int    `json:"singleCheckSumTotalCount"`
		RangeCheckSumList        []struct {
			SingleCheckSumCount int `json:"singleCheckSumCount"`
			RangeValue          struct {
				RangeStartId string `json:"rangeStartId"`
				RangeEndId   string `json:"rangeEndId"`
			} `json:"rangeValue"`
			SingleCheckSumList []struct {
				RecordUniqueKeyValues string `json:"recordUniqueKeyValues"`
				CheckSum              string `json:"checkSum"`
			} `json:"singleCheckSumList"`
		} `json:"rangeCheckSumList"`
	} `json:"data"`
}

func parseDocsJSON(t *testing.T, raw string) (RangeKey, []RangeCheckSum) {
	t.Helper()
	var payload docsPayload
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatalf("parse docs JSON: %v", err)
	}
	if payload.CheckSumType != "RANGE_MD5" {
		t.Fatalf("unexpected checkSumType: %s", payload.CheckSumType)
	}

	key := RangeKey{
		SubJobId:     payload.Data.SubJobId,
		DatasourceId: payload.Data.DatasourceId,
		TableName:    payload.Data.TableName,
	}

	ranges := make([]RangeCheckSum, 0, len(payload.Data.RangeCheckSumList))
	for _, r := range payload.Data.RangeCheckSumList {
		rv := RangeValue{
			RangeStartId: r.RangeValue.RangeStartId,
			RangeEndId:   r.RangeValue.RangeEndId,
		}
		list := make([]SingleCheckSum, 0, len(r.SingleCheckSumList))
		for _, sc := range r.SingleCheckSumList {
			list = append(list, SingleCheckSum{
				RecordUniqueKeyValues: sc.RecordUniqueKeyValues,
				CheckSum:              sc.CheckSum,
				SubJobId:              payload.Data.SubJobId,
			})
		}
		ranges = append(ranges, RangeCheckSum{
			RangeValue:         rv,
			SingleCheckSumList: list,
		})
	}
	return key, ranges
}

func TestFunctional_DocsJSON_SaveAndCount(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key, ranges := parseDocsJSON(t, docsJSON)

	if err := store.SaveRangeCheckSum(ctx, key, ranges); err != nil {
		t.Fatalf("SaveRangeCheckSum: %v", err)
	}

	var expectedTotal int
	for _, r := range ranges {
		expectedTotal += len(r.SingleCheckSumList)
	}
	count, err := store.GetRangeCheckSumCount(ctx, key)
	if err != nil {
		t.Fatalf("GetRangeCheckSumCount: %v", err)
	}
	if count != int64(expectedTotal) {
		t.Fatalf("expected count %d, got %d", expectedTotal, count)
	}
	t.Logf("total singleCheckSum count = %d", count)
}

func TestFunctional_DocsJSON_Details(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key, ranges := parseDocsJSON(t, docsJSON)

	if err := store.SaveRangeCheckSum(ctx, key, ranges); err != nil {
		t.Fatalf("SaveRangeCheckSum: %v", err)
	}

	details, err := store.GetAllRangeCheckSumDetails(ctx, key)
	if err != nil {
		t.Fatalf("GetAllRangeCheckSumDetails: %v", err)
	}

	for _, r := range ranges {
		list, ok := details[r.RangeValue]
		if !ok {
			t.Fatalf("missing range %+v", r.RangeValue)
		}
		if len(list) != len(r.SingleCheckSumList) {
			t.Fatalf("range %+v: expected %d records, got %d",
				r.RangeValue, len(r.SingleCheckSumList), len(list))
		}

		lookup := make(map[string]SingleCheckSum, len(list))
		for _, sc := range list {
			lookup[sc.RecordUniqueKeyValues] = sc
		}
		for _, expected := range r.SingleCheckSumList {
			got, exists := lookup[expected.RecordUniqueKeyValues]
			if !exists {
				t.Errorf("missing record %s", expected.RecordUniqueKeyValues)
				continue
			}
			if got.CheckSum != expected.CheckSum {
				t.Errorf("record %s: checkSum want %s, got %s",
					expected.RecordUniqueKeyValues, expected.CheckSum, got.CheckSum)
			}
		}
	}
	t.Log("all singleCheckSum records verified OK")
}

func TestFunctional_DocsJSON_DeleteAndVerify(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key, ranges := parseDocsJSON(t, docsJSON)

	if err := store.SaveRangeCheckSum(ctx, key, ranges); err != nil {
		t.Fatalf("SaveRangeCheckSum: %v", err)
	}

	if err := store.DeleteRangeCheckSum(ctx, key); err != nil {
		t.Fatalf("DeleteRangeCheckSum: %v", err)
	}

	sk := setKey(key)
	if mr.Exists(sk) {
		t.Fatal("set key should not exist after delete")
	}

	count, _ := store.GetRangeCheckSumCount(ctx, key)
	if count != 0 {
		t.Fatalf("expected count 0 after delete, got %d", count)
	}
	t.Log("delete verified: all keys cleaned")
}

func TestFunctional_DocsJSON_TTLVerify(t *testing.T) {
	store, mr := setupTestStore(t)
	defer mr.Close()

	ctx := context.Background()
	key, ranges := parseDocsJSON(t, docsJSON)
	customTTL := 6 * time.Hour

	if err := store.SaveRangeCheckSum(ctx, key, ranges, customTTL); err != nil {
		t.Fatalf("SaveRangeCheckSum with custom TTL: %v", err)
	}

	sk := setKey(key)
	setTTL := mr.TTL(sk)
	if setTTL != customTTL {
		t.Fatalf("set TTL: expected %v, got %v", customTTL, setTTL)
	}

	for _, r := range ranges {
		hk := hashKey(key, r.RangeValue)
		hTTL := mr.TTL(hk)
		if hTTL != customTTL {
			t.Fatalf("hash %s TTL: expected %v, got %v", hk, customTTL, hTTL)
		}
	}
	t.Logf("all keys have TTL = %v", customTTL)
}
