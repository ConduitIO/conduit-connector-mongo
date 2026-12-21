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
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-mongo/config"
	"go.mongodb.org/mongo-driver/event"
)

// openWithoutResumeToken opens a source from a CDC position that has no resume
// token. Opening the change stream works; the resume-token guard then refuses the
// position, so Open fails after it opened a change stream and its cursor.
func openWithoutResumeToken(t *testing.T, commands *event.CommandMonitor) (*Source, error) {
	t.Helper()

	uri := rawURI(t)
	coll := fmt.Sprintf("c_%d", time.Now().UnixNano())
	createCollection(t, uri, "test_source_open_failure", coll)

	s := &Source{
		config: Config{
			Config:        config.Config{URIStr: uri, DB: "test_source_open_failure", Collection: coll},
			BatchSize:     100,
			OrderingField: "_id",
		},
		commandMonitor: commands,
	}
	if err := s.config.Config.Validate(t.Context()); err != nil {
		t.Fatal(err)
	}

	return s, s.Open(t.Context(), opencdc.Position(`{"mode":"cdc","version":2}`))
}

// A failed Open must tell the server to let go of the change stream it opened:
// Conduit does not call Teardown for a connector that did not open, and the
// cursor would stay on the server until it times out.
func TestSource_Open_FailureKillsTheChangeStreamCursor(t *testing.T) {
	var killCursors atomic.Int32
	commands := &event.CommandMonitor{Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
		if e.CommandName == "killCursors" {
			killCursors.Add(1)
		}
	}}

	if _, err := openWithoutResumeToken(t, commands); err == nil {
		t.Fatal("Open from a CDC position without a resume token must fail")
	}
	if killCursors.Load() == 0 {
		t.Fatal("a failed Open left the change stream's cursor open on the server")
	}
}

// Teardown after a failed Open must not panic: a failed Open used to leave a nil
// iterator behind a non-nil interface.
func TestSource_Teardown_AfterFailedOpen(t *testing.T) {
	s, err := openWithoutResumeToken(t, nil)
	if err == nil {
		t.Fatal("Open from a CDC position without a resume token must fail")
	}

	if err := s.Teardown(t.Context()); err != nil {
		t.Fatalf("Teardown after a failed Open: %v", err)
	}
}

// Teardown without Open has nothing to close and must say so without panicking.
func TestSource_Teardown_WithoutOpen(t *testing.T) {
	s := &Source{}
	if err := s.Teardown(t.Context()); err != nil {
		t.Fatalf("Teardown without Open: %v", err)
	}
}
