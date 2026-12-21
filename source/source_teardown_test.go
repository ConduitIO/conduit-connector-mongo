// Copyright © 2023 Meroxa, Inc. & Yalantis
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package source

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// blockingIterator blocks in HasNext until its context ends, like a change
// stream waiting on the server.
type blockingIterator struct {
	entered chan struct{}
	stopped atomic.Bool
}

func (b *blockingIterator) HasNext(ctx context.Context) (bool, error) {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()

	return false, fmt.Errorf("blocked read: %w", ctx.Err())
}

func (b *blockingIterator) Next(context.Context) (opencdc.Record, error) {
	return opencdc.Record{}, errors.New("not reached")
}

func (b *blockingIterator) Stop(context.Context) error {
	b.stopped.Store(true)

	return nil
}

// openWithIterator is a Source whose Open takes an iterator instead of a server,
// so a test can run the real Read and Teardown behind the SDK's middleware.
type openWithIterator struct {
	*Source
	it Iterator
}

func (o *openWithIterator) Open(context.Context, opencdc.Position) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.iterator = o.it

	return nil
}

// parseSourceConfig configures s the way the SDK does, from the parameters in
// connector.yaml, so the middleware sees the settings it would in a pipeline.
func parseSourceConfig(t *testing.T, s sdk.Source, extra map[string]string) {
	t.Helper()

	raw, err := os.ReadFile("../connector.yaml")
	if err != nil {
		t.Fatal(err)
	}
	spec := sdk.YAMLSpecification(string(raw), "test")()

	cfg := config.Config{
		"uri":        "mongodb://localhost:1/?directConnection=true",
		"db":         "d",
		"collection": "c",
	}
	maps.Copy(cfg, extra)

	if err := sdk.Util.ParseConfig(t.Context(), cfg, s.Config(), spec.SourceParams); err != nil {
		t.Fatal(err)
	}
}

// Teardown must return promptly while the SDK's read-ahead goroutine is inside
// Read. The SDK cancels the context of Read and waits 30 s for it; if Read has not
// returned by then, Teardown skips the connector's Teardown and the iterator, the
// cursor and the pool stay open.
func TestSource_Teardown_ReturnsWhileReadIsBlocked(t *testing.T) {
	t.Parallel()

	it := &blockingIterator{entered: make(chan struct{}, 1)}
	inner := &openWithIterator{Source: &Source{}, it: it}
	parseSourceConfig(t, inner, map[string]string{"sdk.batch.size": "2"})
	src := sdk.SourceWithMiddleware(inner)

	if err := src.Open(t.Context(), nil); err != nil {
		t.Fatal(err)
	}

	select {
	case <-it.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the read-ahead goroutine never called the iterator")
	}

	// Well below the SDK's 30 s and the iterator call timeout.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	start := time.Now()
	if err := src.Teardown(ctx); err != nil {
		t.Fatalf("Teardown with a Read in flight: %v (after %s)", err, time.Since(start))
	}
	if !it.stopped.Load() {
		t.Fatal("the connector's Teardown did not run: the iterator was not stopped")
	}
}

// Read returns the context error when its context is cancelled, and does not wait
// for the iterator call timeout.
func TestSource_Read_ReturnsWhenCancelled(t *testing.T) {
	t.Parallel()

	it := &blockingIterator{entered: make(chan struct{}, 1)}
	s := &Source{iterator: it}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := s.Read(ctx)
		done <- err
	}()

	<-it.entered
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Read did not return after its context was cancelled")
	}
}

// Open runs with the context the SDK cancels at Teardown, and Teardown waits for
// Open. An Open that is waiting for a server (server selection lasts 5 s here)
// must give up when its context is cancelled.
func TestSource_Open_ReturnsWhenCancelled(t *testing.T) {
	t.Parallel()

	s := &Source{}
	parseSourceConfig(t, s, map[string]string{"uri": "mongodb://127.0.0.1:1/?directConnection=true"})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Open(ctx, nil) }()

	time.Sleep(200 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Open of an unreachable server must fail")
		}
	case <-time.After(2 * time.Second): // server selection alone takes 5 s
		t.Fatal("Open did not return after its context was cancelled")
	}
}
