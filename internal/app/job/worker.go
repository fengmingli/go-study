package job

import (
	"context"
	"sync"

	"go-study/internal/domain"
)

/**
 * @Author: LFM
 * @Date: 2025/2/25 23:29
 * @Since: 1.0.0
 * @Desc: TODO
 */

type JobWorker struct {
	job         *domain.Job
	repo        JobRepository
	//kafkaClient KafkaProducer
	subJobSem   chan struct{} // SubJob级限流
}

func NewJobWorker(job *domain.Job, repo JobRepository, kafka KafkaProducer) *JobWorker {
	return &JobWorker{
		job:         job,
		repo:        repo,
		//kafkaClient: kafka,
		subJobSem:   make(chan struct{}, 10), // SubJob并发限制
	}
}

func (w *JobWorker) Run(ctx context.Context) error {
	// 状态机转换逻辑
	if err := w.transitionState(domain.JobInitializing); err != nil {
		return err
	}

	// 拆分SubJob
	subJobs, err := w.splitSubJobs()
	if err != nil {
		return w.transitionState(domain.JobFailed)
	}

	if err := w.transitionState(domain.JobCreating); err != nil {
		return err
	}

	var wg sync.WaitGroup
	for _, subJob := range subJobs {
		wg.Add(1)
		go func(sj *domain.SubJob) {
			defer wg.Done()
			w.processSubJob(ctx, sj)
		}(subJob)
	}

	wg.Wait()
	return w.finalizeJob()
}

func (w *JobWorker) transitionState(newState domain.JobState) error {
	validTransitions := map[domain.JobState][]domain.JobState{
		domain.JobPending:      {domain.JobInitializing},
		domain.JobInitializing: {domain.JobCreating},
	}

	if !contains(validTransitions[w.job.State], newState) {
		return ErrInvalidStateTransition
	}

	w.job.State = newState
	return w.repo.UpdateJobState(context.Background(), w.job.ID, newState)
}

func (w *JobWorker) splitSubJobs() ([]*domain.SubJob, error) {
	// 实现具体的拆分逻辑，例如：
	// 1. 从外部系统获取元数据
	// 2. 根据业务规则拆分子任务
	// 3. 初始化SubJob状态
	return []*domain.SubJob{}, nil
}
