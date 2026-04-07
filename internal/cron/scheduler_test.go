package cron

import (
	"context"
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
