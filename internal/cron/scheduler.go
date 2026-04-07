package cron

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"time"
)

type timeSource interface {
	Now() time.Time
	NewTimer(time.Duration) timer
}

type timer interface {
	C() <-chan time.Time
	Stop() bool
}

type realTimeSource struct{}

func (realTimeSource) Now() time.Time {
	return time.Now()
}

func (realTimeSource) NewTimer(d time.Duration) timer {
	return stdTimer{inner: time.NewTimer(d)}
}

type stdTimer struct {
	inner *time.Timer
}

func (t stdTimer) C() <-chan time.Time {
	return t.inner.C
}

func (t stdTimer) Stop() bool {
	return t.inner.Stop()
}

// Option 描述调度器可选配置。
type Option func(*Scheduler)

// WithTimeSource 注入自定义时间源，主要用于测试。
func WithTimeSource(source timeSource) Option {
	return func(s *Scheduler) {
		if source != nil {
			s.timeSource = source
		}
	}
}

// WithErrorHandler 为任务错误提供统一回调。
func WithErrorHandler(handler func(TaskEvent)) Option {
	return func(s *Scheduler) {
		s.errorHandler = handler
	}
}

// WithPanicHandler 为任务 panic 提供统一回调。
func WithPanicHandler(handler func(TaskEvent)) Option {
	return func(s *Scheduler) {
		s.panicHandler = handler
	}
}

// Scheduler 提供本地单进程的秒级 cron 调度能力。
type Scheduler struct {
	mu           sync.RWMutex
	tasks        map[string]*registeredTask
	started      bool
	ctx          context.Context
	cancel       context.CancelFunc
	loops        sync.WaitGroup
	runs         sync.WaitGroup
	timeSource   timeSource
	errorHandler func(TaskEvent)
	panicHandler func(TaskEvent)
}

type registeredTask struct {
	info       TaskInfo
	expression Expression
	handler    TaskHandler

	mu            sync.Mutex
	running       int
	queued        int
	lastReference time.Time
	nextRun       time.Time
	started       bool
	ctx           context.Context
	cancel        context.CancelFunc
}

// NewScheduler 创建调度器实例。
func NewScheduler(options ...Option) *Scheduler {
	s := &Scheduler{
		tasks:      make(map[string]*registeredTask),
		timeSource: realTimeSource{},
	}
	for _, option := range options {
		option(s)
	}
	return s
}

// Register 注册任务但不立即启动执行。
func (s *Scheduler) Register(config TaskConfig) error {
	if config.Name == "" {
		return fmt.Errorf("%w: task name is required", ErrInvalidTaskConfig)
	}
	if config.Handler == nil {
		return fmt.Errorf("%w: task handler is required", ErrInvalidTaskConfig)
	}
	if config.OverlapPolicy == "" {
		config.OverlapPolicy = OverlapPolicySkip
	}
	if config.OverlapPolicy != OverlapPolicySkip && config.OverlapPolicy != OverlapPolicyQueue && config.OverlapPolicy != OverlapPolicyConcurrent {
		return fmt.Errorf("%w: unsupported overlap policy %q", ErrInvalidTaskConfig, config.OverlapPolicy)
	}

	expr, err := ParseExpression(config.Expression, config.Location)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.tasks[config.Name]; exists {
		return ErrTaskExists
	}

	registered := &registeredTask{
		info: TaskInfo{
			Name:          config.Name,
			Expression:    config.Expression,
			Location:      expr.Location(),
			OverlapPolicy: config.OverlapPolicy,
		},
		expression: expr,
		handler:    config.Handler,
	}
	now := s.timeSource.Now()
	registered.lastReference = now
	registered.nextRun, err = expr.Next(now)
	if err != nil {
		return err
	}
	s.tasks[config.Name] = registered
	return nil
}

// Start 启动调度器。
func (s *Scheduler) Start() error {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return ErrSchedulerStarted
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.started = true
	for _, task := range s.tasks {
		task.started = true
		taskCtx, cancel := context.WithCancel(s.ctx)
		task.ctx = taskCtx
		task.cancel = cancel
		s.loops.Add(1)
		go s.runTaskLoop(taskCtx, task)
	}
	s.mu.Unlock()
	return nil
}

// Stop 优雅停止调度器并等待在途任务结束。
func (s *Scheduler) Stop(ctx context.Context) error {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return ErrSchedulerStopped
	}
	s.started = false
	if s.cancel != nil {
		s.cancel()
	}
	s.mu.Unlock()

	loopsDone := make(chan struct{})
	go func() {
		s.loops.Wait()
		close(loopsDone)
	}()

	runsDone := make(chan struct{})
	go func() {
		s.runs.Wait()
		close(runsDone)
	}()

	for _, ch := range []<-chan struct{}{loopsDone, runsDone} {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// NextRun 返回指定任务的下一次计划执行时间。
func (s *Scheduler) NextRun(taskName string) (time.Time, error) {
	s.mu.RLock()
	task, ok := s.tasks[taskName]
	s.mu.RUnlock()
	if !ok {
		return time.Time{}, ErrTaskNotFound
	}
	return task.snapshotNextRun()
}

// Tasks 返回已注册任务的只读列表。
func (s *Scheduler) Tasks() []TaskInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	items := make([]TaskInfo, 0, len(s.tasks))
	for _, task := range s.tasks {
		items = append(items, task.info)
	}
	return items
}

func (s *Scheduler) runTaskLoop(ctx context.Context, task *registeredTask) {
	defer s.loops.Done()
	for {
		nextRun, err := task.snapshotNextRun()
		if err != nil {
			return
		}
		wait := time.Until(nextRun)
		if customNow := s.timeSource.Now(); !customNow.IsZero() {
			wait = nextRun.Sub(customNow.In(nextRun.Location()))
		}
		if wait < 0 {
			wait = 0
		}
		timer := s.timeSource.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case firedAt := <-timer.C():
			s.dispatch(task, nextRun, firedAt)
			if err := task.advanceFrom(nextRun); err != nil {
				return
			}
		}
	}
}

func (s *Scheduler) dispatch(task *registeredTask, scheduledAt, firedAt time.Time) {
	task.mu.Lock()
	switch task.info.OverlapPolicy {
	case OverlapPolicySkip:
		if task.running > 0 {
			task.mu.Unlock()
			return
		}
	case OverlapPolicyQueue:
		if task.running > 0 {
			task.queued++
			task.mu.Unlock()
			return
		}
	}
	task.running++
	task.mu.Unlock()

	s.runs.Add(1)
	go s.execute(task, scheduledAt, firedAt)
}

func (s *Scheduler) execute(task *registeredTask, scheduledAt, firedAt time.Time) {
	defer s.runs.Done()
	event := TaskEvent{
		TaskName:    task.info.Name,
		ScheduledAt: scheduledAt,
		StartedAt:   firedAt,
	}
	defer func() {
		event.FinishedAt = s.timeSource.Now().In(scheduledAt.Location())
		if recovered := recover(); recovered != nil {
			event.Panic = &PanicInfo{
				TaskName: task.info.Name,
				Value:    recovered,
				Stack:    debug.Stack(),
				At:       event.FinishedAt,
			}
			if s.panicHandler != nil {
				s.panicHandler(event)
			}
		} else if event.Err != nil && s.errorHandler != nil {
			s.errorHandler(event)
		}
		queued := task.finishRun()
		if queued {
			s.dispatch(task, event.FinishedAt, event.FinishedAt)
		}
	}()
	ctx := context.Background()
	if task.ctx != nil {
		ctx = task.ctx
	}
	event.Err = task.handler(ctx)
}

func (t *registeredTask) snapshotNextRun() (time.Time, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.nextRun.IsZero() {
		return time.Time{}, ErrSchedulerStopped
	}
	return t.nextRun, nil
}

func (t *registeredTask) advanceFrom(reference time.Time) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	nextRun, err := t.expression.Next(reference)
	if err != nil {
		return err
	}
	t.lastReference = reference
	t.nextRun = nextRun
	return nil
}

func (t *registeredTask) finishRun() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.running > 0 {
		t.running--
	}
	if t.info.OverlapPolicy == OverlapPolicyQueue && t.queued > 0 {
		t.queued--
		return true
	}
	return false
}
