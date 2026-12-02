package vmprovisioner

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func withLatestReleaseServer(t *testing.T, h http.HandlerFunc) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	orig := githubLatestReleaseURL
	githubLatestReleaseURL = srv.URL
	t.Cleanup(func() { githubLatestReleaseURL = orig })
}

func TestRunnerDownloadURL_FailedLatestLookupIsError(t *testing.T) {
	withLatestReleaseServer(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unavailable", http.StatusBadGateway)
	})

	url, err := runnerDownloadURL("")
	if err == nil {
		t.Fatal("expected latest-release lookup failure to be returned")
	}
	if url != "" {
		t.Fatalf("expected no download URL on lookup failure, got %q", url)
	}
	if strings.Contains(err.Error(), "2.335.1") || strings.Contains(url, "2.335.1") {
		t.Fatalf("lookup failure substituted a pinned runner version: %v", err)
	}
	if !strings.Contains(err.Error(), "502") {
		t.Fatalf("expected the GitHub status in the error, got %v", err)
	}
}

func TestRunnerDownloadURL_LatestLookupNetworkError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	srv.Close()
	orig := githubLatestReleaseURL
	githubLatestReleaseURL = srv.URL
	t.Cleanup(func() { githubLatestReleaseURL = orig })

	url, err := runnerDownloadURL("")
	if err == nil {
		t.Fatal("expected a network error from the latest-release lookup")
	}
	if url != "" {
		t.Fatalf("expected no download URL on lookup failure, got %q", url)
	}
	if strings.Contains(err.Error(), "2.335.1") {
		t.Fatalf("lookup failure substituted a pinned runner version: %v", err)
	}
}

func TestRunnerDownloadURL_EmptyReleaseTagIsError(t *testing.T) {
	withLatestReleaseServer(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"tag_name":""}`)
	})

	url, err := runnerDownloadURL("")
	if err == nil {
		t.Fatal("expected an empty release tag to be an error")
	}
	if url != "" {
		t.Fatalf("expected no download URL, got %q", url)
	}
}

func TestRunnerDownloadURL_UsesLatestReleaseTag(t *testing.T) {
	withLatestReleaseServer(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"tag_name":"v2.338.2"}`)
	})

	url, err := runnerDownloadURL("")
	if err != nil {
		t.Fatalf("runnerDownloadURL: %v", err)
	}
	osName, arch := platform()
	want := fmt.Sprintf("https://github.com/actions/runner/releases/download/v2.338.2/actions-runner-%s-%s-2.338.2.tar.gz", osName, arch)
	if url != want {
		t.Fatalf("url = %q, want %q", url, want)
	}
}

func TestRunnerDownloadURL_ExplicitVersionSkipsLatestLookup(t *testing.T) {
	called := false
	withLatestReleaseServer(t, func(w http.ResponseWriter, r *http.Request) {
		called = true
		http.Error(w, "should not be called", http.StatusInternalServerError)
	})

	url, err := runnerDownloadURL("2.338.2")
	if err != nil {
		t.Fatalf("runnerDownloadURL: %v", err)
	}
	if called {
		t.Fatal("explicit version must not query the latest-release API")
	}
	osName, arch := platform()
	want := fmt.Sprintf("https://github.com/actions/runner/releases/download/v2.338.2/actions-runner-%s-%s-2.338.2.tar.gz", osName, arch)
	if url != want {
		t.Fatalf("url = %q, want %q", url, want)
	}
}

func TestInstall_FailedLatestLookupReturnsError(t *testing.T) {
	withLatestReleaseServer(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unavailable", http.StatusBadGateway)
	})

	// SSH is never reached when the version cannot be resolved. A nil
	// client panics if Install falls through to a download.
	g := New(nil, "", nil)
	err := g.Install(context.Background(), "192.0.2.1", "")
	if err == nil {
		t.Fatal("expected Install to return the latest-release lookup error")
	}
	if strings.Contains(err.Error(), "2.335.1") {
		t.Fatalf("Install substituted a pinned runner version: %v", err)
	}
	if !strings.Contains(err.Error(), "resolve runner download URL") {
		t.Fatalf("error = %v", err)
	}
}
