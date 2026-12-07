/*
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
package maintenance

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func sessionClient(t *testing.T) *fake.ClientBuilder {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	return fake.NewClientBuilder().WithScheme(scheme)
}

func TestCompleteSessionCompareAndSwap(t *testing.T) {
	c := sessionClient(t).Build()
	ctx := context.Background()

	st, err := StartSession(ctx, c, "default", "host-1")
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	if st.Status != StatusActive || st.CurrentHost != "host-1" {
		t.Fatalf("session = %+v", st)
	}

	// Another host or opID is a no-op.
	if completed, err := CompleteSession(ctx, c, "default", "host-2", st.OpID); err != nil || completed {
		t.Fatalf("CompleteSession wrong host: completed=%v err=%v", completed, err)
	}
	if completed, err := CompleteSession(ctx, c, "default", "host-1", "other-op"); err != nil || completed {
		t.Fatalf("CompleteSession wrong opID: completed=%v err=%v", completed, err)
	}
	got, _, err := LoadSession(ctx, c, "default")
	if err != nil {
		t.Fatalf("LoadSession: %v", err)
	}
	if got.Status != StatusActive || got.ActiveSessions != 1 {
		t.Fatalf("session changed by wrong host/opID: %+v", got)
	}

	if completed, err := CompleteSession(ctx, c, "default", "host-1", st.OpID); err != nil || !completed {
		t.Fatalf("CompleteSession: completed=%v err=%v", completed, err)
	}
	got, _, err = LoadSession(ctx, c, "default")
	if err != nil {
		t.Fatalf("LoadSession after completion: %v", err)
	}
	if got.Status != StatusCompleted || got.ActiveSessions != 0 || got.CurrentHost != "" {
		t.Fatalf("completed session = %+v", got)
	}

	// A completed session is a no-op.
	if completed, err := CompleteSession(ctx, c, "default", "host-1", st.OpID); err != nil || !completed {
		t.Fatalf("CompleteSession completed: completed=%v err=%v", completed, err)
	}
}
