// Package cron 提供本地单进程的秒级 cron 调度能力。
//
// 核心能力：
//   - 六段秒级 cron 表达式解析（秒 分 时 日 月 周）
//   - 本地单进程调度器，支持多任务并发
//   - 三种重叠执行策略：skip / queue / concurrent
//   - 支持运行时动态注册与注销任务
//   - 可注入时间源与日志器
//   - 统一的错误与 panic 处理回调
package cron

import (
	"log/slog"

	"github.com/modern-magic-go/cron/internal/cron"
)

// 错误类型导出
var (
	ErrInvalidExpression = cron.ErrInvalidExpression
	ErrInvalidTaskConfig = cron.ErrInvalidTaskConfig
	ErrTaskExists        = cron.ErrTaskExists
	ErrTaskNotFound      = cron.ErrTaskNotFound
	ErrSchedulerStarted  = cron.ErrSchedulerStarted
	ErrSchedulerStopped  = cron.ErrSchedulerStopped
)

// 重叠执行策略常量
const (
	OverlapPolicySkip       = cron.OverlapPolicySkip
	OverlapPolicyQueue      = cron.OverlapPolicyQueue
	OverlapPolicyConcurrent = cron.OverlapPolicyConcurrent
)

// 版本信息
const (
	ModuleVersion      = cron.ModuleVersion
	CompatibilityNotes = cron.CompatibilityNotes
)

// 类型别名导出
type (
	Expression    = cron.Expression
	Scheduler     = cron.Scheduler
	Option        = cron.Option
	TaskConfig    = cron.TaskConfig
	TaskInfo      = cron.TaskInfo
	TaskEvent     = cron.TaskEvent
	TaskHandler   = cron.TaskHandler
	PanicInfo     = cron.PanicInfo
	VersionInfo   = cron.VersionInfo
	OverlapPolicy = cron.OverlapPolicy
)

// 函数导出
var (
	ParseExpression     = cron.ParseExpression
	MustParseExpression = cron.MustParseExpression
	NewScheduler        = cron.NewScheduler
	WithTimeSource      = cron.WithTimeSource
	WithErrorHandler    = cron.WithErrorHandler
	WithPanicHandler    = cron.WithPanicHandler
	WithLogger          = cron.WithLogger
	GetVersionInfo      = cron.GetVersionInfo
)

type Logger = slog.Logger
