package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// 状态定义
type JobState string
type SubJobState string
type TaskState string

const (
	JobPending      JobState = "pending"
	JobInitializing JobState = "initializing"
	JobCreating     JobState = "creating"
	JobRunning      JobState = "running"
	JobCompleted    JobState = "completed"
	JobFailed       JobState = "failed"

	SubJobWaiting               SubJobState = "waiting"
	SubJobDeliveryReady         SubJobState = "deliveryReady"
	SubJobComparedReady         SubJobState = "comparedReady"
	SubJobComparedFinish        SubJobState = "comparedFinish"
	SubJobFailureHandlerWaiting SubJobState = "failureHandlerWaiting"
	SubJobFailureHandlerFinish  SubJobState = "failureHandlerFinish"
	SubJobCompleted             SubJobState = "completed"

	TaskPending TaskState = "pending"
	TaskRunning TaskState = "running"
	TaskSuccess TaskState = "success"
	TaskFailed  TaskState = "failed"
)

// 数据结构定义
type Job struct {
	ID        string
	State     JobState
	SubJobs   []*SubJob
	CreatedAt time.Time
	mu        sync.Mutex
}

type SubJob struct {
	ID    string
	JobID string
	State SubJobState
	Tasks []*Task
	mu    sync.Mutex
}

type Task struct {
	ID       string
	SubJobID string
	State    TaskState
}

// 管理器定义
type JobManager struct {
	jobs        sync.Map
	subJobs     sync.Map
	jobQueue    chan *Job
	subJobQueue chan *SubJob
}

// Worker定义
type JobWorker struct {
	manager   *JobManager
	rateLimit time.Duration
}

type SubJobWorker struct {
	manager   *JobManager
	rateLimit time.Duration
}

// 初始化管理器
func NewJobManager() *JobManager {
	return &JobManager{
		jobQueue:    make(chan *Job, 1000),
		subJobQueue: make(chan *SubJob, 10000),
	}
}

// Job Worker实现
func (w *JobWorker) Start(ctx context.Context) {
	ticker := time.NewTicker(w.rateLimit)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case job := <-w.manager.jobQueue:
			select {
			case <-ticker.C:
				w.processJob(job)
			case <-ctx.Done():
				return
			}
		}
	}
}

func (w *JobWorker) processJob(job *Job) {
	job.mu.Lock()
	defer job.mu.Unlock()

	switch job.State {
	case JobPending:
		createSubJobs(job)
		job.State = JobInitializing
	case JobInitializing:
		if allSubJobsCreated(job) {
			job.State = JobCreating
		}
	case JobCreating:
		if allTasksCreated(job) {
			job.State = JobRunning
		}
	}
}

// SubJob Worker实现
func (w *SubJobWorker) Start(ctx context.Context) {
	ticker := time.NewTicker(w.rateLimit)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case subJob := <-w.manager.subJobQueue:
			select {
			case <-ticker.C:
				w.processSubJob(subJob)
			case <-ctx.Done():
				return
			}
		}
	}
}

func (w *SubJobWorker) processSubJob(subJob *SubJob) {
	subJob.mu.Lock()
	defer subJob.mu.Unlock()

	switch subJob.State {
	case SubJobWaiting:
		createTasks(subJob)
		subJob.State = SubJobDeliveryReady
	case SubJobDeliveryReady:
		deliverTasks(subJob)
		subJob.State = SubJobComparedReady
	case SubJobComparedReady:
		if compareResults(subJob) {
			subJob.State = SubJobComparedFinish
		}
	case SubJobComparedFinish:
		handleCompletion(subJob)
		subJob.State = SubJobCompleted
	}
}

// 辅助函数
func createSubJobs(job *Job) {
	// 创建子任务逻辑
	subJobs := make([]*SubJob, 0)
	for i := 0; i < 5; i++ { // 示例创建5个子任务
		subJob := &SubJob{
			ID:    fmt.Sprintf("subjob-%s-%d", job.ID, i),
			JobID: job.ID,
			State: SubJobWaiting,
		}
		subJobs = append(subJobs, subJob)
		job.manager.subJobQueue <- subJob
	}
	job.SubJobs = subJobs
}

func allSubJobsCreated(job *Job) bool {
	for _, subJob := range job.SubJobs {
		if subJob.State == SubJobWaiting {
			return false
		}
	}
	return true
}

// 限速启动器
func main() {
	manager := NewJobManager()

	jobWorker := &JobWorker{
		manager:   manager,
		rateLimit: 100 * time.Millisecond, // 10 jobs/s
	}

	subJobWorker := &SubJobWorker{
		manager:   manager,
		rateLimit: 10 * time.Millisecond, // 100 subjobs/s
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go jobWorker.Start(ctx)
	go subJobWorker.Start(ctx)

	// 示例创建初始Job
	initialJob := &Job{
		ID:        "job-1",
		State:     JobPending,
		CreatedAt: time.Now(),
	}
	manager.jobQueue <- initialJob

	// 保持运行
	select {}
}
