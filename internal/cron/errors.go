package cron

import "errors"

var (
	// ErrInvalidExpression 表示 Cron 表达式不合法。
	ErrInvalidExpression = errors.New("cron: invalid expression")
	// ErrInvalidTaskConfig 表示任务配置不合法。
	ErrInvalidTaskConfig = errors.New("cron: invalid task config")
	// ErrTaskExists 表示任务名已存在。
	ErrTaskExists = errors.New("cron: task already exists")
	// ErrTaskNotFound 表示任务不存在。
	ErrTaskNotFound = errors.New("cron: task not found")
	// ErrSchedulerStarted 表示调度器已经启动。
	ErrSchedulerStarted = errors.New("cron: scheduler already started")
	// ErrSchedulerStopped 表示调度器已经停止或尚未启动。
	ErrSchedulerStopped = errors.New("cron: scheduler stopped")
)
