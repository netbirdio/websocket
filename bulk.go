//go:build !js

package websocket

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"

	"github.com/netbirdio/websocket/internal/errd"
)

var errBulkWriterClosed = errors.New("BulkWriter is closed")

// BulkWriter writes multiple WebSocket messages to a Conn while deferring
// the underlying bufio flush. Each Write call produces a single complete
// WebSocket frame on the wire (one frame, fin=true). The bufio buffer is
// only flushed when Flush or Close is called.
//
// Useful for fan-out servers writing many small frames per connection,
// where one write() syscall per frame becomes a goroutine-scheduling
// bottleneck (a 4-vCPU host can be pinned at ~12% CPU yet still hit
// multi-second p99 latency once you have ~2,000 per-conn writer
// goroutines each cycling through write+flush).
//
// Concurrency: only one BulkWriter can be open at a time per Conn, and
// no concurrent Conn.Write or Conn.Writer call can run while a
// BulkWriter is open — they will block until the BulkWriter is closed.
// Control frames (ping, pong, close) are unaffected and continue to
// flush immediately even mid-bulk.
//
// You must call Close to release the connection for further writes.
// Calling Close on an already-closed BulkWriter is a no-op.
//
// Not available when compiling to Wasm, the browser controls buffering there.
type BulkWriter struct {
	c      *Conn
	ctx    context.Context
	closed atomic.Bool
}

// BulkWriter returns a BulkWriter that lets the caller write multiple
// WebSocket messages to c before flushing the underlying TCP buffer.
//
// Only one writer (BulkWriter or message Writer) can be open at a time.
// This call will block until any previously-open writer is closed.
//
// The returned BulkWriter holds the message-level write lock for its
// entire lifetime. Callers must Close it; the connection cannot be
// written to again (via Write/Writer/BulkWriter) until they do.
func (c *Conn) BulkWriter(ctx context.Context) (*BulkWriter, error) {
	err := c.msgWriter.mu.lock(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to open bulk writer: %w", err)
	}
	return &BulkWriter{c: c, ctx: ctx}, nil
}

// Write writes one complete WebSocket message to the underlying buffer
// as a single frame with fin=true. The buffer is NOT flushed; call
// Flush or Close to commit pending frames to the connection.
//
// Compression is not supported on this path — the message is always
// written as a non-flate data frame. If you need permessage-deflate,
// use Conn.Write or Conn.Writer instead.
func (bw *BulkWriter) Write(typ MessageType, p []byte) (err error) {
	defer errd.Wrap(&err, "failed to bulk write")

	_, err = bw.c.writeFrame(bw.ctx, true, false, opcode(typ), p, bw)
	return err
}

// Flush flushes any frames written via Write to the underlying
// connection. Useful for batching N frames then committing without
// closing the BulkWriter.
func (bw *BulkWriter) Flush() (err error) {
	defer errd.Wrap(&err, "failed to flush bulk writer")

	if bw.closed.Load() {
		return errBulkWriterClosed
	}
	return bw.c.flushBufio(bw.ctx)
}

// Close flushes any pending frames and releases the connection for
// further writes. Calling Close more than once is a no-op.
//
// If the flush fails the connection is closed, so frames of a failed
// batch are never sent by a later write.
func (bw *BulkWriter) Close() (err error) {
	defer errd.Wrap(&err, "failed to close bulk writer")

	if !bw.closed.CompareAndSwap(false, true) {
		return nil
	}
	defer bw.c.msgWriter.mu.unlock()

	err = bw.c.flushBufio(bw.ctx)
	if err != nil {
		_ = bw.c.close()
	}
	return err
}

// flushBufio flushes c.bw under writeFrameMu, matching the locking
// discipline of writeFrame so a flush cannot interleave with a frame
// header/payload write from a control frame.
func (c *Conn) flushBufio(ctx context.Context) (err error) {
	err = c.writeFrameMu.lock(ctx)
	if err != nil {
		return err
	}
	defer c.writeFrameMu.unlock()

	defer func() {
		if err == nil {
			return
		}
		if ctx.Err() != nil {
			err = ctx.Err()
		} else if c.isClosed() {
			err = net.ErrClosed
		}
	}()

	if c.setupWriteTimeout(ctx) {
		defer c.clearWriteTimeout()
	}
	return c.bw.Flush()
}
