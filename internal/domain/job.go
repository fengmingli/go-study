package domain

import (
	"fmt"
	"sync"
)

/**
 * @Author: LFM
 * @Date: 2025/2/25 23:49
 * @Since: 1.0.0
 * @Desc: TODO
 */

// domain/job.go
type JobState string

const (
	JobPending      JobState = "pending"
	JobInitializing JobState = "initializing"
	JobCreating     JobState = "creating"
	JobRunning      JobState = "running"
	JobCompleted    JobState = "completed"
	JobFailed       JobState = "failed"
)

type Job struct {
	ID      string
	State   JobState
	SubJobs []*SubJob
	mu      sync.RWMutex
}

//
//func (j *Job) Transition(target JobState) error {
//	j.mu.Lock()
//	defer j.mu.Unlock()
//
//	// 状态转换规则验证
//	switch j.State {
//	case JobPending:
//		if target != JobInitializing { return ErrInvalidTransition }
//	case JobInitializing:
//		if target != JobCreating { return ErrInvalidTransition }
//		// 完整规则参考用户定义的状态机‌:ml-citation{ref="1,3" data="citationList"}
//	}
//	j.State = target
//	return nil
//}

// domain/job.go
func (j *Job) Transition(target JobState) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	// 验证状态转换合法性（规则参考前序设计）‌:ml-citation{ref="1,2" data="citationList"}
	if !isValidTransition(j.State, target) {
		return ErrInvalidTransition
	}

	// 开启数据库事务
	tx := repo.BeginTransaction()
	defer tx.RollbackIfNotCommitted()

	// 原子化操作：先更新内存状态，再持久化到数据库
	oldState := j.State
	j.State = target

	if err := tx.UpdateJobState(j.ID, target); err != nil {
		j.State = oldState // 状态回滚
		return fmt.Errorf("database update failed: %w", err)
	}

	tx.Commit()
	return nil
}
