package domain

/**
 * @Author: LFM
 * @Date: 2025/2/25 23:26
 * @Since: 1.0.0
 * @Desc: TODO
 */

//type JobState string
type SubJobState string
type TaskState string

const (
	//JobPending      JobState = "pending"
	//JobInitializing JobState = "initializing"
	//JobCreating     JobState = "creating"
	//JobRunning      JobState = "running"
	//JobCompleted    JobState = "completed"
	//JobFailed       JobState = "failed"

	SubJobWaiting            SubJobState = "waiting"
	SubJobDeliveryReady      SubJobState = "deliveryReady"
	SubJobComparedReady      SubJobState = "comparedReady"
	SubJobComparedFinish     SubJobState = "comparedFinish"
	SubJobFailureHandlerWait SubJobState = "failureHandlerWaiting"
	SubJobFailureHandlerDone SubJobState = "failureHandlerFinish"
	SubJobCompleted          SubJobState = "completed"

	TaskPending TaskState = "pending"
	TaskRunning TaskState = "running"
	TaskSuccess TaskState = "success"
	TaskFailed  TaskState = "failed"
)
