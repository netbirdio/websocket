//go:build !js

package websocket_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/netbirdio/websocket"
	"github.com/netbirdio/websocket/internal/test/assert"
	"github.com/netbirdio/websocket/internal/test/wstest"
)

// TestBulkWriter_Roundtrip writes N messages via a BulkWriter and asserts
// the peer receives all N as separate WebSocket messages, in order.
func TestBulkWriter_Roundtrip(t *testing.T) {
	t.Parallel()

	c1, c2 := wstest.Pipe(nil, nil)
	defer c1.CloseNow()
	defer c2.CloseNow()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const N = 50
	payloads := make([][]byte, N)
	for i := range payloads {
		payloads[i] = []byte{byte(i), 'x', 'y', 'z'}
	}

	errCh := make(chan error, 1)
	go func() {
		bw, err := c1.BulkWriter(ctx)
		if err != nil {
			errCh <- err
			return
		}
		for _, p := range payloads {
			if err := bw.Write(websocket.MessageBinary, p); err != nil {
				errCh <- err
				return
			}
		}
		errCh <- bw.Close()
	}()

	for i := 0; i < N; i++ {
		typ, got, err := c2.Read(ctx)
		assert.Success(t, err)
		assert.Equal(t, "msg type", websocket.MessageBinary, typ)
		assert.Equal(t, "payload", payloads[i], got)
	}
	assert.Success(t, <-errCh)
}

// TestBulkWriter_FlushMidBatch confirms Flush commits already-written
// frames without closing the BulkWriter.
func TestBulkWriter_FlushMidBatch(t *testing.T) {
	t.Parallel()

	c1, c2 := wstest.Pipe(nil, nil)
	defer c1.CloseNow()
	defer c2.CloseNow()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	type readResult struct {
		typ websocket.MessageType
		p   []byte
		err error
	}
	results := make(chan readResult, 4)
	go func() {
		for {
			typ, p, err := c2.Read(ctx)
			results <- readResult{typ, p, err}
			if err != nil {
				return
			}
		}
	}()

	bw, err := c1.BulkWriter(ctx)
	assert.Success(t, err)

	for i := 0; i < 3; i++ {
		assert.Success(t, bw.Write(websocket.MessageText, []byte("hello")))
	}
	assert.Success(t, bw.Flush())

	for i := 0; i < 3; i++ {
		r := <-results
		assert.Success(t, r.err)
		assert.Equal(t, "payload", []byte("hello"), r.p)
	}

	assert.Success(t, bw.Write(websocket.MessageText, []byte("post-flush")))
	assert.Success(t, bw.Close())

	r := <-results
	assert.Success(t, r.err)
	assert.Equal(t, "post-flush payload", []byte("post-flush"), r.p)
}

// TestBulkWriter_DoubleClose confirms Close is idempotent.
func TestBulkWriter_DoubleClose(t *testing.T) {
	t.Parallel()

	c1, c2 := wstest.Pipe(nil, nil)
	defer c1.CloseNow()
	defer c2.CloseNow()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bw, err := c1.BulkWriter(ctx)
	assert.Success(t, err)
	assert.Success(t, bw.Close())
	assert.Success(t, bw.Close())
}

// TestBulkWriter_WriteAfterCloseError confirms Write returns an error
// after Close.
func TestBulkWriter_WriteAfterCloseError(t *testing.T) {
	t.Parallel()

	c1, c2 := wstest.Pipe(nil, nil)
	defer c1.CloseNow()
	defer c2.CloseNow()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bw, err := c1.BulkWriter(ctx)
	assert.Success(t, err)
	assert.Success(t, bw.Close())

	err = bw.Write(websocket.MessageText, []byte("x"))
	if err == nil {
		t.Fatal("expected error writing to closed BulkWriter")
	}
}

// TestBulkWriter_ReleasesWriteLock confirms a normal Conn.Write succeeds
// after the BulkWriter is closed.
func TestBulkWriter_ReleasesWriteLock(t *testing.T) {
	t.Parallel()

	c1, c2 := wstest.Pipe(nil, nil)
	defer c1.CloseNow()
	defer c2.CloseNow()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	got := make(chan []byte, 2)
	go func() {
		for {
			_, p, err := c2.Read(ctx)
			if err != nil {
				return
			}
			got <- p
		}
	}()

	errCh := make(chan error, 1)
	go func() {
		bw, err := c1.BulkWriter(ctx)
		if err != nil {
			errCh <- err
			return
		}
		if err := bw.Write(websocket.MessageText, []byte("a")); err != nil {
			errCh <- err
			return
		}
		if err := bw.Close(); err != nil {
			errCh <- err
			return
		}
		errCh <- c1.Write(ctx, websocket.MessageText, []byte("b"))
	}()
	assert.Success(t, <-errCh)

	for _, want := range []string{"a", "b"} {
		assert.Equal(t, "payload", []byte(want), <-got)
	}
}

// countingConn wraps a net.Conn and counts Write calls. Used by the
// benchmark + syscall-coalesce test below to prove the BulkWriter
// emits a single underlying Write per Flush regardless of how many
// frames went into it.
type countingConn struct {
	net.Conn
	writes atomic.Int64
}

func (c *countingConn) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(p)
}

// hijackedPipe builds a server-side websocket.Conn over a net.Conn we
// control, so the test can intercept underlying Writes. Returns the
// server conn and the counting wrapper.
//
// Mirrors the shape of wstest.Pipe, but exposes the server-side
// underlying net.Conn so we can count Write calls on it.
func hijackedPipe(t testing.TB) (clientConn, serverConn *websocket.Conn, serverWrites *countingConn) {
	t.Helper()

	clientPipe, serverPipe := net.Pipe()
	serverWrites = &countingConn{Conn: serverPipe}

	tt := fakeBulkTransport{
		h: func(w http.ResponseWriter, r *http.Request) {
			c, err := websocket.Accept(w, r, nil)
			if err != nil {
				t.Errorf("accept: %v", err)
				return
			}
			serverConn = c
		},
		clientPipe: clientPipe,
		serverPipe: serverWrites,
	}

	dialOpts := &websocket.DialOptions{
		HTTPClient: &http.Client{Transport: tt},
	}
	cc, _, err := websocket.Dial(context.Background(), "ws://example.com", dialOpts)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	clientConn = cc
	return clientConn, serverConn, serverWrites
}

type fakeBulkTransport struct {
	h          http.HandlerFunc
	clientPipe net.Conn
	serverPipe net.Conn
}

func (t fakeBulkTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	hj := bulkHijacker{
		ResponseRecorder: httptest.NewRecorder(),
		serverConn:       t.serverPipe,
	}
	t.h.ServeHTTP(hj, r)
	resp := hj.ResponseRecorder.Result()
	if resp.StatusCode == http.StatusSwitchingProtocols {
		resp.Body = t.clientPipe
	}
	return resp, nil
}

type bulkHijacker struct {
	*httptest.ResponseRecorder
	serverConn net.Conn
}

var _ http.Hijacker = bulkHijacker{}

func (hj bulkHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return hj.serverConn, bufio.NewReadWriter(
		bufio.NewReader(hj.serverConn),
		bufio.NewWriter(hj.serverConn),
	), nil
}

// TestBulkWriter_CoalescesSyscalls is the smoking-gun test for the
// motivation in coder/websocket#563: 100 small frames written via a
// BulkWriter must produce exactly one underlying net.Conn.Write call
// (the single Flush at Close), versus 100 calls when written via the
// per-message Conn.Write API.
func TestBulkWriter_CoalescesSyscalls(t *testing.T) {
	t.Parallel()

	cClient, cServer, counter := hijackedPipe(t)
	defer cClient.CloseNow()
	defer cServer.CloseNow()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Drain from the client side concurrently so writes don't block.
	doneRead := make(chan struct{})
	go func() {
		defer close(doneRead)
		for {
			_, _, err := cClient.Read(ctx)
			if err != nil {
				return
			}
		}
	}()

	const N = 100
	payload := []byte("hello") // 5-byte payload, ~7-byte frame header => fits 100x in 4 KiB bufio buf

	// Reset counter after the websocket handshake.
	counter.writes.Store(0)

	bw, err := cServer.BulkWriter(ctx)
	assert.Success(t, err)
	for i := 0; i < N; i++ {
		assert.Success(t, bw.Write(websocket.MessageText, payload))
	}
	assert.Success(t, bw.Close())

	bulkWrites := counter.writes.Load()
	if bulkWrites != 1 {
		t.Fatalf("BulkWriter: want 1 underlying Write, got %d", bulkWrites)
	}

	counter.writes.Store(0)
	for i := 0; i < N; i++ {
		assert.Success(t, cServer.Write(ctx, websocket.MessageText, payload))
	}
	perFrameWrites := counter.writes.Load()
	if perFrameWrites != N {
		t.Fatalf("Conn.Write: want %d underlying Writes, got %d", N, perFrameWrites)
	}

	t.Logf("BulkWriter: %d underlying Write(s) for %d frames; Conn.Write: %d for %d frames",
		bulkWrites, N, perFrameWrites, N)
}

// BenchmarkBulkWriterVsConnWrite measures the syscall delta. Run with
//
//	go test -run=^$ -bench=BulkWriterVsConnWrite -benchmem .
//
// The interesting number is `bytes-per-write`: BulkWriter should report
// one underlying Write per N frames, Conn.Write reports one per frame.
func BenchmarkBulkWriterVsConnWrite(b *testing.B) {
	const framesPerBatch = 32
	payload := []byte(`{"type":"ping","seq":1}`)

	b.Run("BulkWriter", func(b *testing.B) {
		cClient, cServer, counter := hijackedPipe(b)
		defer cClient.CloseNow()
		defer cServer.CloseNow()
		ctx := context.Background()

		go drainReads(cClient, ctx)

		// Pre-handshake writes don't count.
		counter.writes.Store(0)

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			bw, err := cServer.BulkWriter(ctx)
			if err != nil {
				b.Fatal(err)
			}
			for j := 0; j < framesPerBatch; j++ {
				if err := bw.Write(websocket.MessageText, payload); err != nil {
					b.Fatal(err)
				}
			}
			if err := bw.Close(); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(counter.writes.Load())/float64(b.N), "writes/op")
		b.ReportMetric(float64(b.N*framesPerBatch), "frames")
	})

	b.Run("ConnWrite", func(b *testing.B) {
		cClient, cServer, counter := hijackedPipe(b)
		defer cClient.CloseNow()
		defer cServer.CloseNow()
		ctx := context.Background()

		go drainReads(cClient, ctx)

		counter.writes.Store(0)

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for j := 0; j < framesPerBatch; j++ {
				if err := cServer.Write(ctx, websocket.MessageText, payload); err != nil {
					b.Fatal(err)
				}
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(counter.writes.Load())/float64(b.N), "writes/op")
		b.ReportMetric(float64(b.N*framesPerBatch), "frames")
	})
}

func drainReads(c *websocket.Conn, ctx context.Context) {
	for {
		_, _, err := c.Read(ctx)
		if err != nil {
			return
		}
	}
}

// TestWriteBufferSize checks that both ends take the write buffer size from
// their options and still carry a message larger than the default buffer.
func TestWriteBufferSize(t *testing.T) {
	t.Parallel()

	d1, d2 := wstest.Pipe(nil, nil)
	defer d1.CloseNow()
	defer d2.CloseNow()
	assert.Equal(t, "default client write buffer", 4096, d1.WriteBufferSize())
	assert.Equal(t, "default server write buffer", 4096, d2.WriteBufferSize())

	const size = 16 << 10
	c1, c2 := wstest.Pipe(
		&websocket.DialOptions{WriteBufferSize: size},
		&websocket.AcceptOptions{WriteBufferSize: size},
	)
	defer c1.CloseNow()
	defer c2.CloseNow()
	assert.Equal(t, "client write buffer", size, c1.WriteBufferSize())
	assert.Equal(t, "server write buffer", size, c2.WriteBufferSize())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	payload := bytes.Repeat([]byte{'a'}, 8<<10)
	directions := []struct {
		name     string
		from, to *websocket.Conn
	}{
		{"client to server", c1, c2},
		{"server to client", c2, c1},
	}
	for _, dir := range directions {
		errc := make(chan error, 1)
		go func() {
			bw, err := dir.from.BulkWriter(ctx)
			if err != nil {
				errc <- err
				return
			}
			if err := bw.Write(websocket.MessageBinary, payload); err != nil {
				_ = bw.Close()
				errc <- err
				return
			}
			errc <- bw.Close()
		}()

		_, got, err := dir.to.Read(ctx)
		assert.Success(t, err)
		assert.Equal(t, dir.name, payload, got)
		assert.Success(t, <-errc)
	}
}

func TestBulkWriter_FlushRespectsContext(t *testing.T) {
	t.Parallel()

	commits := []struct {
		name string
		fn   func(*websocket.BulkWriter) error
	}{
		{"Flush", (*websocket.BulkWriter).Flush},
		{"Close", (*websocket.BulkWriter).Close},
	}
	for _, commit := range commits {
		t.Run(commit.name, func(t *testing.T) {
			t.Parallel()

			c1, c2 := wstest.Pipe(nil, nil)
			defer c1.CloseNow()
			defer c2.CloseNow()

			// c1 never reads, so the flush blocks on the unbuffered pipe.
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()

			bw, err := c2.BulkWriter(ctx)
			assert.Success(t, err)
			assert.Success(t, bw.Write(websocket.MessageText, []byte("hello")))

			errc := make(chan error, 1)
			go func() {
				errc <- commit.fn(bw)
			}()

			select {
			case err := <-errc:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("want context.DeadlineExceeded, got %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("still blocked 5s after a 100ms context deadline")
			}
		})
	}
}

func TestBulkWriter_ConcurrentClose(t *testing.T) {
	t.Parallel()

	c1, c2 := wstest.Pipe(nil, nil)
	defer c1.CloseNow()
	defer c2.CloseNow()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go drainReads(c1, ctx)

	bw, err := c2.BulkWriter(ctx)
	assert.Success(t, err)
	assert.Success(t, bw.Write(websocket.MessageText, []byte("hello")))

	const closers = 8
	errs := make(chan error, closers)
	var wg sync.WaitGroup
	for i := 0; i < closers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- bw.Close()
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		assert.Success(t, err)
	}
	assert.Success(t, c2.Write(ctx, websocket.MessageText, []byte("after")))
}

func TestBulkWriter_FailedCloseClosesConn(t *testing.T) {
	t.Parallel()

	// A cancelled context fails Close only when the lock select picks
	// ctx.Done, so retry until one Close reports an error.
	for i := 0; i < 50; i++ {
		c1, c2 := wstest.Pipe(nil, nil)
		go drainReads(c1, context.Background())

		ctx, cancel := context.WithCancel(context.Background())
		bw, err := c2.BulkWriter(ctx)
		assert.Success(t, err)
		assert.Success(t, bw.Write(websocket.MessageText, []byte("hello")))
		cancel()

		closeErr := bw.Close()
		var writeErr error
		if closeErr != nil {
			writeCtx, writeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			writeErr = c2.Write(writeCtx, websocket.MessageText, []byte("after"))
			writeCancel()
		}
		c1.CloseNow()
		c2.CloseNow()

		if closeErr == nil {
			continue
		}
		if writeErr == nil {
			t.Fatal("write succeeded on a connection whose BulkWriter failed to close")
		}
		return
	}
	t.Fatal("Close never failed with a cancelled context")
}

func TestBulkWriter_WriteDuringClose(t *testing.T) {
	t.Parallel()

	for i := 0; i < 300; i++ {
		c1, c2 := wstest.Pipe(nil, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		go drainReads(c1, ctx)

		bw, err := c2.BulkWriter(ctx)
		assert.Success(t, err)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for bw.Write(websocket.MessageText, []byte("hello")) == nil {
			}
		}()
		go func() {
			defer wg.Done()
			_ = bw.Close()
		}()
		wg.Wait()

		buffered := c2.WriteBuffered()
		cancel()
		c1.CloseNow()
		c2.CloseNow()
		if buffered != 0 {
			t.Fatalf("iteration %d: %d bytes left in the write buffer after Close", i, buffered)
		}
	}
}
