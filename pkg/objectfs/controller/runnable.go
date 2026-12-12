/*
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
)

// Runnable manages the lifecycle of a single background task: start once with a context
// and function, error on duplicate start or start after stop, and stop cancels and waits.
type Runnable struct {
	// mu coordinates lifecycle transitions and guards started, closed, and cancel.
	mu sync.Mutex
	// started records whether Start has been called to prevent duplicate runs. Guarded by mu.
	started bool
	// closed records whether Stop has been called. Guarded by mu.
	closed bool
	// cancel cancels the running function's context when Stop is called. Guarded by mu.
	cancel context.CancelFunc
	// wg coordinates waiting for the background function to exit during Stop. Requires no lock.
	wg sync.WaitGroup
}

// Start starts fn in a background goroutine with a context derived from ctx.
// Returns an error if called more than once, after Stop, or with a nil fn.
// Requires no locks held.
func (r *Runnable) Start(ctx context.Context, fn func(ctx context.Context)) error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return errors.New("already closed")
	}
	if r.started {
		r.mu.Unlock()
		return errors.New("already started")
	}
	if fn == nil {
		r.mu.Unlock()
		return errors.New("nil function")
	}
	r.started = true
	runCtx, runCancel := context.WithCancel(ctx)
	r.cancel = runCancel
	r.wg.Add(1)
	r.mu.Unlock()

	go func() {
		defer r.wg.Done()
		fn(runCtx)
	}()
	return nil
}

// Stop cancels the running function's context and waits for its goroutine to exit.
// Requires no locks held.
func (r *Runnable) Stop() {
	r.mu.Lock()
	r.closed = true
	if r.cancel != nil {
		r.cancel()
	}
	r.mu.Unlock()
	r.wg.Wait()
}

// runnable is the per-component lifecycle interface satisfied by *Runnable.
type runnable interface {
	Start(ctx context.Context, fn func(ctx context.Context)) error
	Stop()
}

type groupComponent struct {
	name     string
	run      func(ctx context.Context)
	runnable runnable
}

// RunnableGroup owns a sequence of Runnables that start in registration order
// and stop in reverse order.
type RunnableGroup struct {
	mu         sync.Mutex
	components []groupComponent // Guarded by mu.
	started    bool             // Guarded by mu.
	closed     bool             // Guarded by mu.
}

// Add registers a named component with the group. Must be called before Start or Stop.
func (g *RunnableGroup) Add(name string, run func(ctx context.Context)) {
	g.add(name, run, &Runnable{})
}

func (g *RunnableGroup) add(name string, run func(ctx context.Context), runner runnable) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.started || g.closed {
		panic("controller: RunnableGroup.Add called after Start or Stop")
	}
	g.components = append(g.components, groupComponent{name: name, run: run, runnable: runner})
}

// Start starts registered components in order, unwinding already-started ones in
// reverse order on failure. Returns an error on duplicate Start or after Stop.
func (g *RunnableGroup) Start(ctx context.Context) error {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return errors.New("already closed")
	}
	if g.started {
		g.mu.Unlock()
		return errors.New("already started")
	}
	g.started = true
	components := slices.Clone(g.components)
	g.mu.Unlock()

	for i, component := range components {
		if err := component.runnable.Start(ctx, component.run); err != nil {
			for j := i - 1; j >= 0; j-- {
				components[j].runnable.Stop()
			}
			return fmt.Errorf("start %s: %w", component.name, err)
		}
	}
	return nil
}

// Stop stops registered components in reverse order and waits for each to exit.
// Safe to call more than once and after a failed Start.
func (g *RunnableGroup) Stop() {
	g.mu.Lock()
	g.closed = true
	components := slices.Clone(g.components)
	g.mu.Unlock()

	for i := len(components) - 1; i >= 0; i-- {
		components[i].runnable.Stop()
	}
}
