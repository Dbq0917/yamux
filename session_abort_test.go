// Copyright IBM Corp. 2026
// SPDX-License-Identifier: MPL-2.0

package yamux

import (
	"errors"
	"io"
	"testing"
	"time"
)

// abortSession closes a session with a non-graceful cause and waits for the
// teardown to finish, so every stream has observed the abort before assertions.
func abortSession(t *testing.T, s *Session) {
	t.Helper()
	s.exitErr(ErrKeepAliveTimeout)
	select {
	case <-s.CloseChan():
	case <-time.After(time.Second):
		t.Fatal("session did not close")
	}
}

// TestStream_AbortReturnsFailure asserts that an abnormal session teardown
// fails in-flight and future stream operations with the shutdown cause rather
// than io.EOF, which is reserved for a graceful peer-driven end of stream.
func TestStream_AbortReturnsFailure(t *testing.T) {
	conf := testConfNoKeepAlive()
	clientConn, serverConn := testConnPipe(t)
	client, server := testClientServerConfig(t, clientConn, serverConn, conf, conf.Clone())

	// Streams are asserted on the server session, the one we abort directly,
	// so the recorded shutdown cause is deterministic.
	if _, err := client.OpenStream(); err != nil {
		t.Fatal(err)
	}
	serverReadStream, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}

	if _, err := client.OpenStream(); err != nil {
		t.Fatal(err)
	}
	serverWriteStream, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}

	readErrCh := make(chan error, 1)
	go func() {
		_, rerr := serverReadStream.Read(make([]byte, 4))
		readErrCh <- rerr
	}()

	writeErrCh := make(chan error, 1)
	go func() {
		// Keep writing until the send window and send queue are exhausted so
		// the write is genuinely blocked when the session aborts.
		chunk := make([]byte, initialStreamWindow)
		var werr error
		for werr == nil {
			_, werr = serverWriteStream.Write(chunk)
		}
		writeErrCh <- werr
	}()

	// Let both operations block before the abort.
	time.Sleep(30 * time.Millisecond)
	abortSession(t, server)

	select {
	case rerr := <-readErrCh:
		if !errors.Is(rerr, ErrKeepAliveTimeout) {
			t.Fatalf("blocked read should fail with the shutdown cause, got: %v", rerr)
		}
		if rerr == io.EOF {
			t.Fatal("abnormal teardown must not be reported as io.EOF")
		}
	case <-time.After(time.Second):
		t.Fatal("blocked read did not unblock")
	}

	select {
	case werr := <-writeErrCh:
		if !errors.Is(werr, ErrKeepAliveTimeout) {
			t.Fatalf("blocked write should fail with the shutdown cause, got: %v", werr)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked write did not unblock")
	}

	// Future operations on aborted streams keep failing with the cause.
	if _, err := serverReadStream.Read(make([]byte, 4)); !errors.Is(err, ErrKeepAliveTimeout) {
		t.Fatalf("post-abort read got: %v", err)
	}
	if _, err := serverWriteStream.Write(make([]byte, 1)); !errors.Is(err, ErrKeepAliveTimeout) {
		t.Fatalf("post-abort write got: %v", err)
	}

	// Accept and Open surface the same cause.
	if _, err := server.Accept(); !errors.Is(err, ErrKeepAliveTimeout) {
		t.Fatalf("Accept after abort got: %v", err)
	}
	// The client only sees the transport break, so it reports its own
	// shutdown rather than the server's keep-alive cause.
	if _, err := client.Open(); !errors.Is(err, ErrSessionShutdown) {
		t.Fatalf("Open on the peer session got: %v", err)
	}
}

// TestStream_AbortPreservesBufferedData verifies that data already delivered
// into a stream's receive buffer is not silently discarded on teardown: it is
// readable first, and the failure only surfaces once the buffer is drained.
func TestStream_AbortPreservesBufferedData(t *testing.T) {
	conf := testConfNoKeepAlive()
	clientConn, serverConn := testConnPipe(t)
	client, server := testClientServerConfig(t, clientConn, serverConn, conf, conf.Clone())

	clientStream, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	serverSide, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}

	payload := []byte("hello")
	if _, err := clientStream.Write(payload); err != nil {
		t.Fatal(err)
	}

	// Wait until the payload is fully buffered on the server-side stream.
	deadline := time.Now().Add(time.Second)
	serverSide.recvLock.Lock()
	for serverSide.recvBuf == nil || serverSide.recvBuf.Len() != len(payload) {
		serverSide.recvLock.Unlock()
		time.Sleep(5 * time.Millisecond)
		if time.Now().After(deadline) {
			t.Fatal("payload was not buffered in time")
		}
		serverSide.recvLock.Lock()
	}
	serverSide.recvLock.Unlock()

	// Abort the very session that holds the buffered stream.
	abortSession(t, server)

	buf := make([]byte, len(payload))
	n, err := serverSide.Read(buf)
	if err != nil {
		t.Fatalf("buffered data must be delivered before the failure: %v", err)
	}
	if n != len(payload) || string(buf) != string(payload) {
		t.Fatalf("bad payload: n=%d buf=%q", n, buf)
	}

	// Once the buffer is drained, the abnormal teardown surfaces as an error
	// and never as io.EOF.
	if _, err := serverSide.Read(buf); !errors.Is(err, ErrKeepAliveTimeout) {
		t.Fatalf("drained aborted stream should fail with the cause, got: %v", err)
	}
	if _, err := serverSide.Read(buf); err == io.EOF {
		t.Fatal("abnormal teardown must not be reported as io.EOF")
	}
}

// TestStream_GracefulCloseStillReturnsEOF pins the graceful semantics: an
// explicit session close ends idle streams with io.EOF.
func TestStream_GracefulCloseStillReturnsEOF(t *testing.T) {
	conf := testConfNoKeepAlive()
	clientConn, serverConn := testConnPipe(t)
	client, server := testClientServerConfig(t, clientConn, serverConn, conf, conf.Clone())

	clientStream, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.AcceptStream(); err != nil {
		t.Fatal(err)
	}

	readErrCh := make(chan error, 1)
	go func() {
		_, rerr := clientStream.Read(make([]byte, 4))
		readErrCh <- rerr
	}()

	time.Sleep(20 * time.Millisecond)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case rerr := <-readErrCh:
		if rerr != io.EOF {
			t.Fatalf("graceful close should return io.EOF, got: %v", rerr)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked read did not unblock")
	}
}
