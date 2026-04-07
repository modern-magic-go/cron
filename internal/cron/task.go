package cron

import (
	"context"
	"time"
)

// OverlapPolicy 定义同一任务触发重叠时的本地执行策略。
type OverlapPolicy string

const (
	// OverlapPolicySkip 表示若上一次执行未结束，则跳过本次触发。
	OverlapPolicySkip OverlapPolicy = "skip"
	// OverlapPolicyQueue 表示若上一次执行未结束，则将本次触发排队。
	OverlapPolicyQueue OverlapPolicy = "queue"
	// OverlapPolicyConcurrent 表示允许同一任务并发执行。
	OverlapPolicyConcurrent OverlapPolicy = "concurrent"
)

// TaskHandler 定义任务执行函数。
type TaskHandler func(context.Context) error

// PanicInfo 描述任务执行 panic 的上下文。
type PanicInfo struct {
	TaskName string
	Value    any
	Stack    []byte
	At       time.Time
}

// TaskConfig 描述可注册任务的公共配置。
type TaskConfig struct {
	Name          string
	Expression    string
	Location      *time.Location
	OverlapPolicy OverlapPolicy
	Handler       TaskHandler
}

// TaskInfo 描述已注册任务的只读信息。
type TaskInfo struct {
	Name          string
	Expression    string
	Location      *time.Location
	OverlapPolicy OverlapPolicy
}

// TaskEvent 描述一次任务执行的上下文。
type TaskEvent struct {
	TaskName    string
	ScheduledAt time.Time
	StartedAt   time.Time
	FinishedAt  time.Time
	Err         error
	Panic       *PanicInfo
}
