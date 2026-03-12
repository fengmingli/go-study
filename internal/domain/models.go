package domain

import "time"

/**
 * @Author: LFM
 * @Date: 2025/2/25 23:27
 * @Since: 1.0.0
 * @Desc: TODO
 */

//type Job struct {
//	ID        string
//	State     JobState
//	SubJobs   []*SubJob
//	Version   int // 乐观锁版本号‌
//	CreatedAt time.Time
//	UpdatedAt time.Time
//}


// 更新时增加版本校验
//UPDATE jobs SET state = ?, version = version + 1 WHERE id = ? AND version = ?


type SubJob struct {
	ID        string
	JobID     string
	State     SubJobState
	Tasks     []*Task
	CreatedAt time.Time
}

type Task struct {
	ID        string
	SubJobID  string
	State     TaskState
	Result    string
	CreatedAt time.Time
}
