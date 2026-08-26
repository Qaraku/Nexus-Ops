package engine

import (
	"context"
	"sync"
)

// engineLifecycle owns the in-process lifecycle invariant for Engine:
// once shutdown starts, no new workflow run may be registered, while every
// run that was already accepted remains cancellable and waitable.
type engineLifecycle struct {
	lifecycleCtx    context.Context
	lifecycleCancel context.CancelFunc

	submitMu   sync.RWMutex
	accepting  bool
	startupErr error

	runsMu sync.Mutex
	runs   map[string]context.CancelFunc
	runWG  sync.WaitGroup

	shutdownOnce sync.Once
	shutdownDone chan struct{}
}

func newEngineLifecycle() engineLifecycle {
	ctx, cancel := context.WithCancel(context.Background())
	return engineLifecycle{
		lifecycleCtx:    ctx,
		lifecycleCancel: cancel,
		accepting:       true,
		runs:            make(map[string]context.CancelFunc),
		shutdownDone:    make(chan struct{}),
	}
}

// guardSubmission keeps shutdown's write lock out until an accepted
// submission has either failed or registered its run with the WaitGroup.
func (l *engineLifecycle) guardSubmission() (release func(), err error) {
	l.submitMu.RLock()
	if !l.accepting {
		var rejectErr error = ErrShuttingDown
		if l.startupErr != nil {
			rejectErr = l.startupErr
		}
		l.submitMu.RUnlock()
		return nil, rejectErr
	}
	return l.submitMu.RUnlock, nil
}

func (l *engineLifecycle) markStartupFailed(err error) {
	l.submitMu.Lock()
	l.accepting = false
	l.startupErr = err
	l.submitMu.Unlock()
}

// registerRun must be called while the caller holds the submission guard.
// That ordering prevents WaitGroup.Add from racing with shutdown's Wait.
func (l *engineLifecycle) registerRun(workflowID string) (context.Context, bool) {
	if l.lifecycleCtx.Err() != nil {
		return nil, false
	}
	ctx, cancel := context.WithCancel(l.lifecycleCtx)
	l.runsMu.Lock()
	defer l.runsMu.Unlock()
	if _, exists := l.runs[workflowID]; exists {
		cancel()
		return nil, false
	}
	l.runs[workflowID] = cancel
	l.runWG.Add(1)
	return ctx, true
}

func (l *engineLifecycle) finishRun(workflowID string) {
	l.runsMu.Lock()
	delete(l.runs, workflowID)
	l.runsMu.Unlock()
	l.runWG.Done()
}

func (l *engineLifecycle) cancelRun(workflowID string) {
	l.runsMu.Lock()
	cancel := l.runs[workflowID]
	l.runsMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (l *engineLifecycle) done() <-chan struct{} {
	return l.lifecycleCtx.Done()
}

func (l *engineLifecycle) stopped() bool {
	return l.lifecycleCtx.Err() != nil
}

func (l *engineLifecycle) shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	l.shutdownOnce.Do(func() {
		// Closing the submission gate first guarantees every accepted workflow
		// has completed registerRun before Wait begins.
		l.submitMu.Lock()
		l.accepting = false
		l.lifecycleCancel()

		l.runsMu.Lock()
		for _, cancel := range l.runs {
			cancel()
		}
		l.runsMu.Unlock()
		l.submitMu.Unlock()

		go func() {
			l.runWG.Wait()
			close(l.shutdownDone)
		}()
	})

	select {
	case <-l.shutdownDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
