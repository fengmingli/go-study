package application

import "go-study/internal/domain"

/**
 * @Author: LFM
 * @Date: 2025/2/25 23:53
 * @Since: 1.0.0
 * @Desc: TODO
 */

type Worker struct {
	jobQueue   chan *domain.Job
	jobManager *JobManager
}

func (w *Worker) Start() {
	go func() {
		for job := range w.jobQueue {
			w.jobManager.pendingJobs <- job
		}
	}()
}
