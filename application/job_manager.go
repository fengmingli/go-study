package application

import (
	"sync"

	"go-study/infrastructure"
	"go-study/internal/domain"
)

/**
 * @Author: LFM
 * @Date: 2025/2/25 23:53
 * @Since: 1.0.0
 * @Desc: TODO
 */

// application/job_manager.go
type JobManager struct {
	pendingJobs   chan *domain.Job
	activeJobs    sync.Map
	rateLimiter   *infrastructure.RateLimiter
	//kafkaProducer *infrastructure.KafkaProducer
}

func (jm *JobManager) Start() {
	go func() {
		for job := range jm.pendingJobs {
			jm.rateLimiter.AcquireJobSlot()
			go jm.processJob(job)
		}
	}()
}

func (jm *JobManager) processJob(job *domain.Job) {
	defer jm.rateLimiter.ReleaseJobSlot()

	// 状态机转换
	if err := job.Transition(domain.JobInitializing); err != nil {
		jm.handleFailure(job, err)
		return
	}

	// SubJob处理（带限速）
	subLimiter := jm.rateLimiter.GetSubJobLimiter(job.ID)
	var wg sync.WaitGroup
	for _, subJob := range job.SubJobs {
		subLimiter <- struct{}{}
		wg.Add(1)
		go func(sj *domain.SubJob) {
			defer wg.Done()
			defer func() { <-subLimiter }()
			jm.processSubJob(job, sj)
		}(subJob)
	}
	wg.Wait()

	// 最终状态转换
	job.Transition(domain.JobCompleted)
	//jm.kafkaProducer.Report(job)
}
