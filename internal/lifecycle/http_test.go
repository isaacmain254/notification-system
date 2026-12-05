package lifecycle

import (
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestServeHTTPDrainsInFlightRequestOnCancellation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "finished")
	})}
	ctx, cancel := context.WithCancel(context.Background())
	serverResult := make(chan error, 1)
	go func() { serverResult <- ServeHTTP(ctx, server, listener, time.Second) }()

	type clientResult struct {
		status int
		body   string
		err    error
	}
	responseResult := make(chan clientResult, 1)
	go func() {
		response, err := http.Get("http://" + listener.Addr().String())
		if err != nil {
			responseResult <- clientResult{err: err}
			return
		}
		body, readErr := io.ReadAll(response.Body)
		_ = response.Body.Close()
		responseResult <- clientResult{status: response.StatusCode, body: string(body), err: readErr}
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("request did not reach handler")
	}
	cancel()
	select {
	case err := <-serverResult:
		t.Fatalf("server returned before in-flight handler finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-serverResult:
		if err != nil {
			t.Fatalf("ServeHTTP() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not stop after the request completed")
	}
	response := <-responseResult
	if response.err != nil || response.status != http.StatusOK || response.body != "finished" {
		t.Fatalf("in-flight response = %#v", response)
	}
}
