// Package schedulertask provides a concurrent system for managing and executing tasks.
package main

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// Task defines the interface for a unit of work that can be scheduled.
type Task interface {
	Execute(ctx context.Context) error
	Time() time.Time
	Name() string
	Logging() bool
	Retries() int
	Log(msg string, args ...any)
}

// ExampleTask is the internal implementation of the Task interface.
type ExampleTask struct {
	name       string
	retryCount int
	verbose    bool
	time       time.Time
	f          func(ctx context.Context) error
}

// Execute runs the underlying function of the task.
func (t *ExampleTask) Execute(ctx context.Context) error {
	return t.f(ctx)
}

// New creates a new task instance with functional options.
func New(f func(ctx context.Context) error, options ...func(task *ExampleTask)) Task {
	tsk := &ExampleTask{
		f:    f,
		time: time.Now(),
	}
	for _, o := range options {
		o(tsk)
	}
	return tsk
}

// WithName is a Functional option for configuring a Task.
func WithName(name string) func(*ExampleTask) {
	return func(t *ExampleTask) {
		t.name = name
	}
}

// WithRetry is a Functional option for configuring a Task.
func WithRetry(retryCount int) func(*ExampleTask) {
	return func(t *ExampleTask) {
		t.retryCount = retryCount
	}
}

// WithLogging is a Functional option for configuring a Task.
func WithLogging(verbose bool) func(*ExampleTask) {
	return func(t *ExampleTask) {
		t.verbose = verbose
	}
}

// WithTime is a Functional option for configuring a Task.
func WithTime(executeAt time.Time) func(*ExampleTask) {
	return func(t *ExampleTask) {
		t.time = executeAt
	}
}

// Log emits a structured log message using slog.
func (t *ExampleTask) Log(msg string, args ...any) {
	if t.verbose {
		slog.Info(msg, append(args, "task", t.name)...)
	}
}

func (t *ExampleTask) Time() time.Time {
	return t.time
}

func (t *ExampleTask) Name() string {
	return t.name
}

func (t *ExampleTask) Logging() bool {
	return t.verbose
}

func (t *ExampleTask) Retries() int {
	return t.retryCount
}

// Scheduler handles concurrent task registration and execution logic.
type Scheduler struct {
	tasks []Task
	mu    *sync.Mutex
}

func NewConcurrentTaskScheduler() *Scheduler {
	return &Scheduler{
		mu: &sync.Mutex{},
	}
}

// RegisterTask schedules a task for execution in a new goroutine.
func (s *Scheduler) RegisterTask(t Task) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.tasks = append(s.tasks, t)
}

func (s *Scheduler) ScheduleTasks(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, t := range s.tasks {
		go func() {
			duration := time.Until(t.Time())
			select {
			case <-time.After(duration):
				attempts := t.Retries()
				if attempts == 0 {
					attempts = 1
				}

				for i := range attempts {
					t.Log("Executing task attempt", "attempt", i)

					err := t.Execute(ctx)
					if err == nil {
						t.Log("Task executed successfully")
						break
					}
					slog.Error("Task execution failed", "error", err, "task", t.Name(), "attempt", i)
				}
			case <-ctx.Done():
				slog.Info("Task execution cancelled", "task", t.Name(), "error", ctx.Err())
				return
			}
		}()
	}

	s.tasks = s.tasks[:0]
}
func main() {
	// Create a concurrent task scheduler
	scheduler := NewConcurrentTaskScheduler()

	// Create example tasks and register them in the scheduler

	wg := sync.WaitGroup{}
	wg.Add(2)

	task1 := New(func(ctx context.Context) error {
		wg.Done()
		return nil
	}, WithName("task1"), WithLogging(true), WithTime(time.Now().Add(5*time.Second)))

	task2 := New(func(ctx context.Context) error {
		wg.Done()
		return errors.New("task failed")
	}, WithName("task2"), WithTime(time.Now().Add(5*time.Second)))

	scheduler.RegisterTask(task1)
	scheduler.RegisterTask(task2)

	// Schedule and execute the tasks concurrently
	scheduler.ScheduleTasks(context.Background())
	wg.Wait()

	task3 := New(func(ctx context.Context) error {
		return nil
	}, WithName("task3"), WithTime(time.Now().Add(10*time.Second)))

	scheduler.RegisterTask(task3)

	ctx, _ := context.WithTimeout(context.Background(), 5*time.Second)

	scheduler.ScheduleTasks(ctx)

	time.Sleep(6 * time.Second)
}
