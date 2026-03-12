package repository

import (
	"context"

	"go-study/internal/domain"
)

/**
 * @Author: LFM
 * @Date: 2025/2/25 23:31
 * @Since: 1.0.0
 * @Desc: TODO
 */

type JobRepositoryImpl struct {
	db *gorm.DB
}

func (r *JobRepositoryImpl) GetPendingJobs(ctx context.Context) ([]*domain.Job, error) {
	var jobs []*domain.Job
	if err := r.db.WithContext(ctx).Where("state = ?", domain.JobPending).Find(&jobs).Error; err != nil {
		return nil, err
	}
	return jobs, nil
}
