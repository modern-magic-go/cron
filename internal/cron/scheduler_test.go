package cron

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSchedulerRegisterAndNextRun(t *testing.T) {
	t.Parallel()

	scheduler := NewScheduler()
	err := scheduler.Register(TaskConfig{
		Name:          "heartbeat",
		Expression:    "*/5 * * * * *",
		Location:      time.UTC,
		OverlapPolicy: OverlapPolicySkip,
		Handler: func(context.Context) error {
			return nil
		},
	})
	require.NoError(t, err)

	nextRun, err := scheduler.NextRun("heartbeat")
	require.NoError(t, err)
	require.False(t, nextRun.IsZero())
}

func TestSchedulerStopWithoutStart(t *testing.T) {
	t.Parallel()

	scheduler := NewScheduler()
	err := scheduler.Stop(context.Background())
	require.ErrorIs(t, err, ErrSchedulerStopped)
}

func TestSchedulerOverlapPolicySkip(t *testing.T) {
	t.Parallel()

	scheduler := NewScheduler()
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var count atomic.Int32

	err := scheduler.Register(TaskConfig{
		Name:          "skip-task",
		Expression:    "* * * * * *",
		Location:      time.UTC,
		OverlapPolicy: OverlapPolicySkip,
		Handler: func(context.Context) error {
			count.Add(1)
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
			return nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, scheduler.Start())

	<-started
	time.Sleep(1200 * time.Millisecond)
	close(release)
	require.NoError(t, scheduler.Stop(context.Background()))
	require.EqualValues(t, 1, count.Load())
}

func TestSchedulerOverlapPolicyQueue(t *testing.T) {
	t.Parallel()

	scheduler := NewScheduler()
	firstStarted := make(chan struct{}, 1)
	release := make(chan struct{})
	completed := make(chan struct{}, 2)
	var count atomic.Int32

	err := scheduler.Register(TaskConfig{
		Name:          "queue-task",
		Expression:    "* * * * * *",
		Location:      time.UTC,
		OverlapPolicy: OverlapPolicyQueue,
		Handler: func(context.Context) error {
			current := count.Add(1)
			if current == 1 {
				firstStarted <- struct{}{}
				<-release
			}
			completed <- struct{}{}
			return nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, scheduler.Start())

	<-firstStarted
	time.Sleep(1200 * time.Millisecond)
	close(release)
	<-completed
	<-completed
	require.NoError(t, scheduler.Stop(context.Background()))
	require.GreaterOrEqual(t, count.Load(), int32(2))
}

func TestSchedulerOverlapPolicyConcurrent(t *testing.T) {
	t.Parallel()

	scheduler := NewScheduler()
	var concurrent atomic.Int32
	var maxConcurrent atomic.Int32
	release := make(chan struct{})
	firstTwo := make(chan struct{}, 2)

	err := scheduler.Register(TaskConfig{
		Name:          "concurrent-task",
		Expression:    "* * * * * *",
		Location:      time.UTC,
		OverlapPolicy: OverlapPolicyConcurrent,
		Handler: func(context.Context) error {
			current := concurrent.Add(1)
			for {
				max := maxConcurrent.Load()
				if current <= max || maxConcurrent.CompareAndSwap(max, current) {
					break
				}
			}
			select {
			case firstTwo <- struct{}{}:
			default:
			}
			<-release
			concurrent.Add(-1)
			return nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, scheduler.Start())

	<-firstTwo
	<-firstTwo
	close(release)
	require.NoError(t, scheduler.Stop(context.Background()))
	require.GreaterOrEqual(t, maxConcurrent.Load(), int32(2))
}

func TestSchedulerIsolatesErrorAndPanic(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	events := make([]TaskEvent, 0, 2)
	scheduler := NewScheduler(
		WithErrorHandler(func(event TaskEvent) {
			mu.Lock()
			defer mu.Unlock()
			events = append(events, event)
		}),
		WithPanicHandler(func(event TaskEvent) {
			mu.Lock()
			defer mu.Unlock()
			events = append(events, event)
		}),
	)

	err := scheduler.Register(TaskConfig{
		Name:          "error-task",
		Expression:    "* * * * * *",
		Location:      time.UTC,
		OverlapPolicy: OverlapPolicyConcurrent,
		Handler: func(context.Context) error {
			return context.DeadlineExceeded
		},
	})
	require.NoError(t, err)
	err = scheduler.Register(TaskConfig{
		Name:          "panic-task",
		Expression:    "* * * * * *",
		Location:      time.UTC,
		OverlapPolicy: OverlapPolicyConcurrent,
		Handler: func(context.Context) error {
			panic("boom")
		},
	})
	require.NoError(t, err)

	require.NoError(t, scheduler.Start())
	time.Sleep(1200 * time.Millisecond)
	require.NoError(t, scheduler.Stop(context.Background()))

	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, events)
	var hasError, hasPanic bool
	for _, event := range events {
		if event.Err != nil {
			hasError = true
		}
		if event.Panic != nil {
			hasPanic = true
		}
	}
	require.True(t, hasError)
	require.True(t, hasPanic)
}

func TestSchedulerDynamicRegister(t *testing.T) {
	t.Parallel()

	scheduler := NewScheduler()
	require.NoError(t, scheduler.Start())

	var count atomic.Int32
	release := make(chan struct{})

	err := scheduler.Register(TaskConfig{
		Name:          "dynamic-task",
		Expression:    "* * * * * *",
		Location:      time.UTC,
		OverlapPolicy: OverlapPolicySkip,
		Handler: func(context.Context) error {
			count.Add(1)
			<-release
			return nil
		},
	})
	require.NoError(t, err)

	time.Sleep(1200 * time.Millisecond)
	require.GreaterOrEqual(t, count.Load(), int32(1))

	close(release)
	require.NoError(t, scheduler.Stop(context.Background()))
}

func TestSchedulerUnregister(t *testing.T) {
	t.Parallel()

	scheduler := NewScheduler()
	err := scheduler.Register(TaskConfig{
		Name:          "temp-task",
		Expression:    "* * * * * *",
		Location:      time.UTC,
		OverlapPolicy: OverlapPolicySkip,
		Handler: func(context.Context) error {
			return nil
		},
	})
	require.NoError(t, err)

	nextRun, err := scheduler.NextRun("temp-task")
	require.NoError(t, err)
	require.False(t, nextRun.IsZero())

	err = scheduler.Unregister("temp-task")
	require.NoError(t, err)

	_, err = scheduler.NextRun("temp-task")
	require.ErrorIs(t, err, ErrTaskNotFound)

	require.Len(t, scheduler.Tasks(), 0)
}

func TestSchedulerUnregisterRunningTask(t *testing.T) {
	t.Parallel()

	scheduler := NewScheduler()
	handlerDone := make(chan struct{})
	handlerStarted := make(chan struct{}, 1)

	err := scheduler.Register(TaskConfig{
		Name:          "long-task",
		Expression:    "* * * * * *",
		Location:      time.UTC,
		OverlapPolicy: OverlapPolicySkip,
		Handler: func(context.Context) error {
			handlerStarted <- struct{}{}
			<-handlerDone
			return nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, scheduler.Start())

	<-handlerStarted

	err = scheduler.Unregister("long-task")
	require.NoError(t, err)

	close(handlerDone)

	tasks := scheduler.Tasks()
	for _, task := range tasks {
		require.NotEqual(t, "long-task", task.Name)
	}

	require.NoError(t, scheduler.Stop(context.Background()))
}

func TestSchedulerUnregisterNonExistent(t *testing.T) {
	t.Parallel()

	scheduler := NewScheduler()
	err := scheduler.Unregister("non-existent")
	require.ErrorIs(t, err, ErrTaskNotFound)
}

func TestSchedulerWithNilLogger(t *testing.T) {
	t.Parallel()

	scheduler := NewScheduler(WithLogger(nil))
	err := scheduler.Register(TaskConfig{
		Name:          "silent-task",
		Expression:    "* * * * * *",
		Location:      time.UTC,
		OverlapPolicy: OverlapPolicySkip,
		Handler: func(context.Context) error {
			return nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, scheduler.Start())
	time.Sleep(100 * time.Millisecond)
	require.NoError(t, scheduler.Stop(context.Background()))
}

func TestSchedulerWithCustomLogger(t *testing.T) {
	t.Parallel()

	var logCount atomic.Int32
	testLogger := slog.New(slog.NewTextHandler(nil, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))

	scheduler := NewScheduler(WithLogger(testLogger))

	var mu sync.Mutex
	var logEntries []string

	testLogger = slog.New(testHandler{
		onEmit: func(entry string) {
			mu.Lock()
			defer mu.Unlock()
			logEntries = append(logEntries, entry)
			logCount.Add(1)
		},
	})

	scheduler = NewScheduler(WithLogger(testLogger))
	err := scheduler.Register(TaskConfig{
		Name:          "logged-task",
		Expression:    "* * * * * *",
		Location:      time.UTC,
		OverlapPolicy: OverlapPolicySkip,
		Handler: func(context.Context) error {
			return nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, scheduler.Start())
	time.Sleep(1200 * time.Millisecond)
	require.NoError(t, scheduler.Stop(context.Background()))

	require.Greater(t, logCount.Load(), int32(0))
}

type testHandler struct {
	onEmit func(string)
}

func (h testHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h testHandler) Handle(ctx context.Context, r slog.Record) error {
	if h.onEmit != nil {
		h.onEmit(r.Message)
	}
	return nil
}
func (h testHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h testHandler) WithGroup(string) slog.Handler      { return h }
