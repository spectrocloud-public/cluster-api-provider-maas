package maintenance

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/spectrocloud/maas-client-go/maasclient"
)

// tagServiceAgainst runs the real tag service and MAAS client against a server
// that answers op-update_nodes with status, and a tag listing with no tags.
func tagServiceAgainst(t *testing.T, status int, body string) TagService {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`[]`))
			return
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return NewTagService(maasclient.NewAuthenticatedClientSet(srv.URL, "consumer:token:secret"))
}

// A MAAS error on a tag write must reach the caller, so the out-of-service
// verdict stays pending and the next pass retries it (PCP-8371). Before
// maas-client-go v0.1.13-beta1 a 5xx read as success.
func TestTagServiceReturnsMAASErrorStatus(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(TagService) error
	}{
		{"add to host", func(s TagService) error { return s.AddTagToHost("host", BuildOpTag("op")) }},
		{"add to machine", func(s TagService) error { return s.AddTagToMachine("vm", TagVMControlPlane) }},
		{"remove from host", func(s TagService) error { return s.RemoveTagFromHost("host", BuildOpTag("op")) }},
		{"remove from machine", func(s TagService) error { return s.RemoveTagFromMachine("vm", TagVMControlPlane) }},
		{"create", func(s TagService) error { return s.EnsureTagInInventory(BuildOpTag("op")) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.write(tagServiceAgainst(t, http.StatusInternalServerError, "boom"))
			if status, ok := maasclient.HTTPStatus(err); !ok || status != http.StatusInternalServerError {
				t.Fatalf("want MAAS 500, got %v", err)
			}
		})
	}
}

// Removing a tag that no longer exists is done, so cleanup after the tag
// definition was deleted does not fail.
func TestTagServiceRemoveDeletedTagIsDone(t *testing.T) {
	s := tagServiceAgainst(t, http.StatusNotFound, "No Tag matches the given query.")
	if err := s.RemoveTagFromHost("host", BuildOpTag("op")); err != nil {
		t.Fatalf("RemoveTagFromHost on a deleted tag: %v", err)
	}
}

// A tag created concurrently between the listing and the create still counts
// as present.
func TestTagServiceEnsureTagAlreadyExistsIsDone(t *testing.T) {
	s := tagServiceAgainst(t, http.StatusBadRequest, `{"name": ["Tag with this Name already exists."]}`)
	if err := s.EnsureTagInInventory(BuildOpTag("op")); err != nil {
		t.Fatalf("EnsureTagInInventory on an existing tag: %v", err)
	}
}
