package job

import (
	"context"
	"sync"

	"go-study/internal/domain"
)

/**
 * @Author: LFM
 * @Date: 2025/2/25 23:28
 * @Since: 1.0.0
 * @Desc: TODO
 */

type JobManager struct {
	repo           JobRepository
	kafkaClient    KafkaProducer
	globalSem      chan struct{} // 全局并发控制
	jobWorkers     map[string]*JobWorker
	mu             sync.RWMutex
	rateLimiterCfg RateLimiterConfig // 新增配置
}

func NewJobManager(repo JobRepository, kafka KafkaProducer) *JobManager {
	return &JobManager{
		repo:        repo,
		kafkaClient: kafka,
		globalSem:   make(chan struct{}, 5), // 全局限流5个并发
		jobWorkers:  make(map[string]*JobWorker),
	}
}

func (jm *JobManager) StartJob(ctx context.Context, job *domain.Job) error {
	select {
	case jm.globalSem <- struct{}{}:
		defer func() { <-jm.globalSem }()

		worker := NewJobWorker(job, jm.repo, jm.kafkaClient)
		jm.mu.Lock()
		jm.jobWorkers[job.ID] = worker
		jm.mu.Unlock()

		return worker.Run(ctx)
	default:
		return ErrRateLimitExceeded
	}
}
