package infrastructure

import "sync"

/**
 * @Author: LFM
 * @Date: 2025/2/25 23:54
 * @Since: 1.0.0
 * @Desc: TODO
 */

type RateLimiter struct {
	globalLimiter  chan struct{} // 全局Job限速
	subJobLimiters sync.Map      // 每个Job的SubJob限速器
}

func NewRateLimiter(globalLimit, subJobLimit int) *RateLimiter {
	return &RateLimiter{
		globalLimiter: make(chan struct{}, globalLimit),
	}
}

func (rl *RateLimiter) AcquireJobSlot() {
	rl.globalLimiter <- struct{}{}
}

func (rl *RateLimiter) ReleaseJobSlot() {
	<-rl.globalLimiter
}

func (rl *RateLimiter) GetSubJobLimiter(jobID string) chan struct{} {
	limiter, _ := rl.subJobLimiters.LoadOrStore(jobID, make(chan struct{}, 10)) // 每个Job允许10个SubJob并发
	return limiter.(chan struct{})
}
