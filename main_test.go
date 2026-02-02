package main

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestTask_Options verifies that functional options correctly configure the task fields.
func TestTask_Options(t *testing.T) {
	at := time.Now().Add(time.Hour)
	tsk := New(func(ctx context.Context) error { return nil },
		WithName("test-task"),
		WithRetry(5),
		WithLogging(true),
		WithTime(at),
	)

	if got, want := tsk.Name(), "test-task"; got != want {
		t.Errorf("Name() = %q, want %q", got, want)
	}
	if got, want := tsk.Retries(), 5; got != want {
		t.Errorf("Retries() = %d, want %d", got, want)
	}
	if got, want := tsk.Logging(), true; got != want {
		t.Errorf("Logging() = %v, want %v", got, want)
	}
	if got, want := tsk.Time(), at; !got.Equal(want) {
		t.Errorf("Time() = %v, want %v", got, want)
	}
}

// TestScheduler_Retry verifies that the scheduler retries a failing task the specified number of times.
func TestScheduler_Retry(t *testing.T) {
	scheduler := NewConcurrentTaskScheduler()
	var attempts int32

	task := New(func(ctx context.Context) error {
		atomic.AddInt32(&attempts, 1)
		return errors.New("persistent error")
	}, WithRetry(3), WithName("retry-test"))

	scheduler.RegisterTask(task)
	scheduler.ScheduleTasks(context.Background())

	time.Sleep(100 * time.Millisecond)

	if got, want := atomic.LoadInt32(&attempts), int32(3); got != want {
		t.Errorf("Total execution attempts = %d, want %d", got, want)
	}
}

// TestScheduler_Cancellation verifies that tasks are stopped when the context is canceled.
func TestScheduler_Cancellation(t *testing.T) {
	scheduler := NewConcurrentTaskScheduler()
	ctx, cancel := context.WithCancel(context.Background())

	var executed int32
	task := New(func(ctx context.Context) error {
		atomic.StoreInt32(&executed, 1)
		return nil
	}, WithTime(time.Now().Add(1*time.Second)))

	scheduler.RegisterTask(task)
	scheduler.ScheduleTasks(ctx)

	cancel()
	time.Sleep(1100 * time.Millisecond)

	if got, want := atomic.LoadInt32(&executed), int32(0); got != want {
		t.Errorf("Executed status = %d, want %d (task should have been cancelled)", got, want)
	}
}

// TestScheduler_Concurrency verifies that multiple tasks run at the same time without blocking.
func TestScheduler_Concurrency(t *testing.T) {
	scheduler := NewConcurrentTaskScheduler()
	const count = 5
	var wg sync.WaitGroup
	wg.Add(count)

	start := time.Now()
	for i := 0; i < count; i++ {
		task := New(func(ctx context.Context) error {
			defer wg.Done()
			time.Sleep(500 * time.Millisecond)
			return nil
		})
		scheduler.RegisterTask(task)
	}

	scheduler.ScheduleTasks(context.Background())
	wg.Wait()

	duration := time.Since(start)
	if duration > 1*time.Second {
		t.Errorf("Execution took %v; tasks were likely not concurrent", duration)
	}
}
