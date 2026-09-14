package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// A caller that gives up while queued must be turned away before it reaches a
// handler, so it cannot cancel partway through a transaction.
func TestSequentialAccessMiddlewareRejectsCancelledRequests(t *testing.T) {
	var served int
	release := make(chan struct{})
	handler := sequentialAccessMiddleware()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		served++
		<-release
	}))

	occupied := make(chan struct{})
	go func() {
		defer close(occupied)
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/slow", nil))
	}()

	// Wait for the lock to be held.
	deadline := time.Now().Add(2 * time.Second)
	for served == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if served == 0 {
		t.Fatal("first request never reached the handler")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	queued := httptest.NewRequest(http.MethodGet, "/queued", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, queued)

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("got status %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
	if served != 1 {
		t.Errorf("cancelled request reached the handler: %d requests served", served)
	}

	close(release)
	<-occupied
}

// Health probes must not queue behind a running query, since that is what makes
// them time out and cancel mid-request.
func TestHealthCheckBypassesSerialization(t *testing.T) {
	release := make(chan struct{})
	defer close(release)

	blocked := sequentialAccessMiddleware()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	handler := withHealthCheck(blocked)

	started := make(chan struct{})
	go func() {
		close(started)
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/slow", nil))
	}()
	<-started
	time.Sleep(50 * time.Millisecond)

	done := make(chan int, 1)
	go func() {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, HealthCheckPath, nil))
		done <- rec.Code
	}()

	select {
	case code := <-done:
		if code != http.StatusOK {
			t.Errorf("got status %d, want %d", code, http.StatusOK)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("health check queued behind the running request")
	}
}
