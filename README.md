# cron

本地单进程秒级 cron 调度器，支持六段表达式、动态注册/注销、三种重叠策略与结构化日志。

## 特性

- 六段秒级 cron 表达式（秒 分 时 日 月 周）
- 运行时动态注册与注销任务
- 三种重叠执行策略：`skip` / `queue` / `concurrent`
- 可注入时间源与 `slog.Logger`
- 统一的错误与 panic 处理回调
- 优雅停止，等待在途任务完成

## 安装

```bash
go get github.com/modern-magic-go/cron
```

## 快速开始

```go
package main

import (
	"context"
	"log"
	"time"

	"github.com/modern-magic-go/cron"
)

func main() {
	scheduler := cron.NewScheduler(
		cron.WithErrorHandler(func(event cron.TaskEvent) {
			log.Printf("task %s error: %v", event.TaskName, event.Err)
		}),
		cron.WithPanicHandler(func(event cron.TaskEvent) {
			log.Printf("task %s panicked: %v", event.TaskName, event.Panic.Value)
		}),
	)

	_ = scheduler.Register(cron.TaskConfig{
		Name:          "heartbeat",
		Expression:    "*/10 * * * * *",
		Location:      time.UTC,
		OverlapPolicy: cron.OverlapPolicySkip,
		Handler: func(ctx context.Context) error {
			// 执行任务逻辑
			return nil
		},
	})

	_ = scheduler.Start()

	// 优雅停止
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = scheduler.Stop(ctx)
}
```

## 表达式语法

六段格式：`秒 分 时 日 月 周`

| 字段 | 范围 | 特殊值 |
|------|------|--------|
| 秒 | 0-59 | `*` `,` `-` `/` |
| 分 | 0-59 | `*` `,` `-` `/` |
| 时 | 0-23 | `*` `,` `-` `/` |
| 日 | 1-31 | `*` `,` `-` `/` |
| 月 | 1-12 | `*` `,` `-` `/` |
| 周 | 0-6 | `*` `,` `-` `/`（0=周日，7 也代表周日） |

示例：
- `*/5 * * * * *` — 每 5 秒
- `0 0 9 * * 1-5` — 工作日 9:00:00
- `0 30 2 1 * *` — 每月 1 日 2:30:00

## 重叠策略

| 策略 | 行为 |
|------|------|
| `OverlapPolicySkip` | 上次未结束则跳过本次（默认） |
| `OverlapPolicyQueue` | 上次未结束则排队，结束后立即执行 |
| `OverlapPolicyConcurrent` | 允许并发执行 |

## 高级用法

### 动态注册

```go
scheduler.Start()

// Start 后注册的任务会自动启动 loop
_ = scheduler.Register(cron.TaskConfig{
	Name:       "dynamic-task",
	Expression: "* * * * * *",
	Location:   time.UTC,
	Handler:    myHandler,
})
```

### 注销任务

```go
_ = scheduler.Unregister("task-name")
```

若任务正在运行，会等待当前执行结束后返回。

### 自定义日志器

```go
// 使用自定义 slog.Handler
logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
scheduler := cron.NewScheduler(cron.WithLogger(logger))

// 静默所有日志
scheduler := cron.NewScheduler(cron.WithLogger(nil))
```

### 测试用时间注入

```go
scheduler := cron.NewScheduler(cron.WithTimeSource(myTimeSource))
```

## 版本

当前版本：`v0.1.0`

## License

MIT
