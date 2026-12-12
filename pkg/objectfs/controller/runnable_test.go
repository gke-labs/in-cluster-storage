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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestRunnable verifies that Runnable starts once, errors on duplicate start or start after stop,
// and that Stop cancels the context and waits for the function to return.
// Requires no locks held.
func TestRunnable(t *testing.T) {
	var r Runnable
	ctx := t.Context()

	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})

	err := r.Start(ctx, func(runCtx context.Context) {
		close(entered)
		select {
		case <-runCtx.Done():
		case <-release:
		}
		close(done)
	})
	if err != nil {
		t.Fatalf("first Start failed: %v", err)
	}

	// Starting a second time must return an error.
	if err := r.Start(ctx, func(context.Context) {}); err == nil {
		t.Fatal("expected second Start to return error, got nil")
	}

	// Wait for fn to enter.
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Runnable fn to enter")
	}

	// Stop must cancel runCtx and wait for fn to return.
	r.Stop()

	select {
	case <-done:
	default:
		t.Fatal("expected Stop to wait for fn to return before completing")
	}

	// Starting after Stop must return an error.
	if err := r.Start(ctx, func(context.Context) {}); err == nil {
		t.Fatal("expected Start after Stop to return error, got nil")
	}

	// A Runnable stopped before ever being started must refuse Start and never run the function.
	var freshRunnable Runnable
	freshRunnable.Stop()
	freshFnRan := false
	if err := freshRunnable.Start(ctx, func(context.Context) {
		freshFnRan = true
	}); err == nil {
		t.Fatal("expected Start after Stop on never-started Runnable to return error, got nil")
	}
	if freshFnRan {
		t.Fatal("expected function to never run on stopped Runnable")
	}
}

type recordingRunnable struct {
	name       string
	events     *[]string
	startError error
}

func (r *recordingRunnable) Start(_ context.Context, _ func(context.Context)) error {
	*r.events = append(*r.events, "start:"+r.name)
	return r.startError
}

func (r *recordingRunnable) Stop() {
	*r.events = append(*r.events, "stop:"+r.name)
}

func TestRunnableGroup(t *testing.T) {
	t.Run("start order and reverse stop order", func(t *testing.T) {
		var group RunnableGroup
		var events []string
		for _, name := range []string{"first", "second", "third"} {
			group.add(name, nil, &recordingRunnable{name: name, events: &events})
		}

		if err := group.Start(t.Context()); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		if want := []string{"start:first", "start:second", "start:third"}; !slices.Equal(events, want) {
			t.Fatalf("events after Start = %v, want %v", events, want)
		}
		if err := group.Start(t.Context()); err == nil {
			t.Fatal("expected second Start to fail")
		}

		group.Stop()
		want := []string{"start:first", "start:second", "start:third", "stop:third", "stop:second", "stop:first"}
		if !slices.Equal(events, want) {
			t.Fatalf("events after Stop = %v, want %v", events, want)
		}
		if err := group.Start(t.Context()); err == nil {
			t.Fatal("expected Start after Stop to fail")
		}
	})

	t.Run("reverse stop waits and Stop twice", func(t *testing.T) {
		var group RunnableGroup
		var mu sync.Mutex
		var stopped []string
		names := []string{"first", "second", "third"}
		entered := make([]chan struct{}, len(names))

		for i, name := range names {
			ready := make(chan struct{})
			entered[i] = ready
			group.Add(name, func(ctx context.Context) {
				close(ready)
				<-ctx.Done()
				mu.Lock()
				stopped = append(stopped, name)
				mu.Unlock()
			})
		}

		if err := group.Start(t.Context()); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		for i, ready := range entered {
			select {
			case <-ready:
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for %s to enter", names[i])
			}
		}

		group.Stop()
		group.Stop()
		if want := []string{"third", "second", "first"}; !slices.Equal(stopped, want) {
			t.Fatalf("stop order = %v, want %v", stopped, want)
		}
	})

	t.Run("unwind on failing start", func(t *testing.T) {
		var group RunnableGroup
		var events []string
		injectedError := errors.New("boom")

		group.add("first", nil, &recordingRunnable{name: "first", events: &events})
		group.add("second", nil, &recordingRunnable{name: "second", events: &events})
		group.add("third", nil, &recordingRunnable{name: "third", events: &events, startError: injectedError})
		group.add("fourth", nil, &recordingRunnable{name: "fourth", events: &events})

		err := group.Start(t.Context())
		if !errors.Is(err, injectedError) || !strings.Contains(err.Error(), "third") {
			t.Fatalf("Start error = %v, want wrapped %v naming third", err, injectedError)
		}
		if want := []string{"start:first", "start:second", "start:third", "stop:second", "stop:first"}; !slices.Equal(events, want) {
			t.Fatalf("events after failed Start = %v, want %v", events, want)
		}

		// Also verify real Runnables unwind in reverse order and tolerate Stop after failed Start.
		var realGroup RunnableGroup
		var mu sync.Mutex
		var stopped []string
		fourthRan := false
		for _, name := range []string{"first", "second"} {
			realGroup.Add(name, func(ctx context.Context) {
				<-ctx.Done()
				mu.Lock()
				stopped = append(stopped, name)
				mu.Unlock()
			})
		}
		realGroup.Add("third", nil)
		realGroup.Add("fourth", func(ctx context.Context) { fourthRan = true })

		if err := realGroup.Start(t.Context()); err == nil || !strings.Contains(err.Error(), "third") {
			t.Fatalf("Start error = %v, want error naming third", err)
		}
		if want := []string{"second", "first"}; !slices.Equal(stopped, want) {
			t.Fatalf("unwind stop order = %v, want %v", stopped, want)
		}
		if fourthRan {
			t.Fatal("expected component after failing component not to run")
		}
		realGroup.Stop()
		realGroup.Stop()
	})
}
