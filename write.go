//go:build !js

package websocket

import (
	"bufio"
	"compress/flate"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/coder/websocket/internal/bpool"
	"github.com/coder/websocket/internal/errd"
	"github.com/coder/websocket/internal/util"
)

// Writer returns a writer bounded by the context that will write
// a WebSocket message of type dataType to the connection.
//
// You must close the writer once you have written the entire message.
// Use WriteAndClose or WritePartsAndClose when the final fragment has data.
// Close is retained for messages whose final fragment is empty.
//
// Only one writer can be open at a time, multiple calls will block until the previous writer
// is closed.
func (c *Conn) Writer(ctx context.Context, typ MessageType) (MessageWriter, error) {
	w, err := c.writer(ctx, typ)
	if err != nil {
		return nil, fmt.Errorf("failed to get writer: %w", err)
	}
	return w, nil
}

// Write writes a message to the connection.
//
// See the Writer method if you want to stream a message.
//
// If compression is disabled or the compression threshold is not met, then it
// will write the message in a single frame.
func (c *Conn) Write(ctx context.Context, typ MessageType, p []byte) error {
	_, err := c.write(ctx, typ, p)
	if err != nil {
		return fmt.Errorf("failed to write msg: %w", err)
	}
	return nil
}

type msgWriter struct {
	c *Conn

	mu      *mu
	writeMu *mu
	closed  bool

	ctx    context.Context
	opcode opcode
	flate  bool

	trimWriter  *trimLastFourBytesWriter
	flateWriter *flate.Writer
}

func newMsgWriter(c *Conn) *msgWriter {
	mw := &msgWriter{
		c:       c,
		mu:      newMu(c),
		writeMu: newMu(c),
	}
	return mw
}

func (mw *msgWriter) ensureFlate() {
	if mw.trimWriter == nil {
		mw.trimWriter = &trimLastFourBytesWriter{
			w: util.WriterFunc(mw.write),
		}
	}

	if mw.flateWriter == nil {
		mw.flateWriter = getFlateWriter(mw.trimWriter)
	}
	mw.flate = true
}

func (mw *msgWriter) flateContextTakeover() bool {
	if mw.c.client {
		return !mw.c.copts.clientNoContextTakeover
	}
	return !mw.c.copts.serverNoContextTakeover
}

func (c *Conn) writer(ctx context.Context, typ MessageType) (MessageWriter, error) {
	err := c.msgWriter.reset(ctx, typ)
	if err != nil {
		return nil, err
	}
	return c.msgWriter, nil
}

func (c *Conn) write(ctx context.Context, typ MessageType, p []byte) (int, error) {
	err := c.msgWriter.reset(ctx, typ)
	if err != nil {
		return 0, err
	}
	defer c.msgWriter.mu.unlock()

	if !c.flate() || len(p) < c.flateThreshold {
		return c.writeFrame(ctx, true, false, c.msgWriter.opcode, p)
	}

	return c.msgWriter.writeCompressedFrame(ctx, p)
}

func (mw *msgWriter) writePartsAndClose(parts [][]byte) error {
	err := mw.writeMu.lock(mw.ctx)
	if err != nil {
		return fmt.Errorf("failed to write: %w", err)
	}
	defer mw.writeMu.unlock()

	if mw.closed {
		return errors.New("cannot use closed writer")
	}

	total := 0
	for _, part := range parts {
		if len(part) > int(^uint(0)>>1)-total {
			return errors.New("message parts are too large")
		}
		total += len(part)
	}

	if mw.flate || (mw.c.flate() && mw.opcode != opContinuation && total >= mw.c.flateThreshold) {
		return mw.writeCompressedPartsAndClose(parts)
	}

	_, err = mw.c.writeFrameParts(mw.ctx, true, false, mw.opcode, parts, total)
	if err != nil {
		return fmt.Errorf("failed to write final data frame: %w", err)
	}
	mw.closed = true
	mw.mu.unlock()
	return nil
}

func (mw *msgWriter) writeCompressedPartsAndClose(parts [][]byte) error {
	mw.ensureFlate()

	buf := bpool.Get()
	defer bpool.Put(buf)

	origWriter := mw.trimWriter.w
	mw.trimWriter.w = buf
	defer func() {
		mw.trimWriter.w = origWriter
	}()

	for _, part := range parts {
		if _, err := mw.flateWriter.Write(part); err != nil {
			return fmt.Errorf("failed to compress: %w", err)
		}
	}
	if err := mw.flateWriter.Flush(); err != nil {
		return fmt.Errorf("failed to flush compression: %w", err)
	}
	mw.trimWriter.reset()

	_, err := mw.c.writeFrame(mw.ctx, true, mw.flate, mw.opcode, buf.Bytes())
	if err != nil {
		return fmt.Errorf("failed to write final compressed frame: %w", err)
	}
	mw.closed = true
	if !mw.flateContextTakeover() {
		mw.putFlateWriter()
	}
	mw.mu.unlock()
	return nil
}

// WriteAndClose writes p as the final fragment of the message.
func (mw *msgWriter) WriteAndClose(p []byte) error {
	return mw.writePartsAndClose([][]byte{p})
}

// WritePartsAndClose writes the concatenation of parts as the final fragment
// of the message. The parts are not modified.
func (mw *msgWriter) WritePartsAndClose(parts ...[]byte) error {
	return mw.writePartsAndClose(parts)
}

// Abort releases the writer without sending a final frame.
func (mw *msgWriter) Abort() {
	if err := mw.writeMu.lock(mw.ctx); err != nil {
		return
	}
	defer mw.writeMu.unlock()
	if mw.closed {
		return
	}
	mw.closed = true
	mw.putFlateWriter()
	mw.mu.unlock()
}

func (mw *msgWriter) reset(ctx context.Context, typ MessageType) error {
	err := mw.mu.lock(ctx)
	if err != nil {
		return err
	}

	mw.ctx = ctx
	mw.opcode = opcode(typ)
	mw.flate = false
	mw.closed = false

	mw.trimWriter.reset()

	return nil
}

func (mw *msgWriter) putFlateWriter() {
	if mw.flateWriter != nil {
		putFlateWriter(mw.flateWriter)
		mw.flateWriter = nil
	}
}

// writeCompressedFrame compresses and writes p as a single frame.
func (mw *msgWriter) writeCompressedFrame(ctx context.Context, p []byte) (int, error) {
	err := mw.writeMu.lock(mw.ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to write: %w", err)
	}
	defer mw.writeMu.unlock()

	if mw.closed {
		return 0, errors.New("cannot use closed writer")
	}

	mw.ensureFlate()

	buf := bpool.Get()
	defer bpool.Put(buf)

	// Buffer compressed output so we can write as
	// a single frame instead of chunked frames.
	origWriter := mw.trimWriter.w
	mw.trimWriter.w = buf
	defer func() {
		mw.trimWriter.w = origWriter
	}()

	_, err = mw.flateWriter.Write(p)
	if err != nil {
		return 0, fmt.Errorf("failed to compress: %w", err)
	}

	err = mw.flateWriter.Flush()
	if err != nil {
		return 0, fmt.Errorf("failed to flush compression: %w", err)
	}

	mw.trimWriter.reset()

	if !mw.flateContextTakeover() {
		mw.putFlateWriter()
	}

	mw.closed = true

	_, err = mw.c.writeFrame(ctx, true, true, mw.opcode, buf.Bytes())
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

// Write writes the given bytes to the WebSocket connection.
func (mw *msgWriter) Write(p []byte) (_ int, err error) {
	err = mw.writeMu.lock(mw.ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to write: %w", err)
	}
	defer mw.writeMu.unlock()

	if mw.closed {
		return 0, errors.New("cannot use closed writer")
	}

	defer func() {
		if err != nil {
			err = fmt.Errorf("failed to write: %w", err)
		}
	}()

	if mw.c.flate() {
		// Only enables flate if the length crosses the
		// threshold on the first frame
		if mw.opcode != opContinuation && len(p) >= mw.c.flateThreshold {
			mw.ensureFlate()
		}
	}

	if mw.flate {
		return mw.flateWriter.Write(p)
	}

	return mw.write(p)
}

func (mw *msgWriter) write(p []byte) (int, error) {
	n, err := mw.c.writeFrame(mw.ctx, false, mw.flate, mw.opcode, p)
	if err != nil {
		return n, fmt.Errorf("failed to write data frame: %w", err)
	}
	mw.opcode = opContinuation
	return n, nil
}

// Close ends the message without adding data to its final fragment.
func (mw *msgWriter) Close() (err error) {
	defer errd.Wrap(&err, "failed to close writer")
	return mw.WriteAndClose(nil)
}

func (mw *msgWriter) close() {
	if mw.c.writeBufPooled {
		mw.c.writeFrameMu.forceLock()
		putBufioWriter(mw.c.bw)
	}

	mw.writeMu.forceLock()
	mw.putFlateWriter()
}

func (c *Conn) writeControl(ctx context.Context, opcode opcode, p []byte) error {
	ctx, cancel := context.WithTimeout(ctx, time.Second*5)
	defer cancel()

	_, err := c.writeFrame(ctx, true, false, opcode, p)
	if err != nil {
		return fmt.Errorf("failed to write control frame %v: %w", opcode, err)
	}
	return nil
}

// writeFrame handles all writes to the connection.
func (c *Conn) writeFrame(ctx context.Context, fin bool, flate bool, opcode opcode, p []byte) (_ int, err error) {
	return c.writeFrameParts(ctx, fin, flate, opcode, [][]byte{p}, len(p))
}

func (c *Conn) writeFrameParts(ctx context.Context, fin bool, flate bool, opcode opcode, parts [][]byte, payloadLength int) (_ int, err error) {
	err = c.writeFrameMu.lock(ctx)
	if err != nil {
		return 0, err
	}
	defer c.writeFrameMu.unlock()

	defer func() {
		if c.isClosed() && opcode == opClose {
			err = nil
		}
		if err != nil {
			if ctx.Err() != nil {
				err = ctx.Err()
			} else if c.isClosed() {
				err = net.ErrClosed
			}
			err = fmt.Errorf("failed to write frame: %w", err)
		}
	}()

	c.closeStateMu.Lock()
	closeSentErr := c.closeSentErr
	c.closeStateMu.Unlock()
	if closeSentErr != nil {
		return 0, net.ErrClosed
	}

	select {
	case <-c.closed:
		return 0, net.ErrClosed
	default:
	}
	if c.setupWriteTimeout(ctx) {
		defer c.clearWriteTimeout()
	}

	c.writeHeader.fin = fin
	c.writeHeader.opcode = opcode
	c.writeHeader.payloadLength = int64(payloadLength)

	if c.client {
		c.writeHeader.masked = true
		_, err = io.ReadFull(rand.Reader, c.writeHeaderBuf[:4])
		if err != nil {
			return 0, fmt.Errorf("failed to generate masking key: %w", err)
		}
		c.writeHeader.maskKey = binary.LittleEndian.Uint32(c.writeHeaderBuf[:])
	}

	c.writeHeader.rsv1 = false
	if flate && (opcode == opText || opcode == opBinary) {
		c.writeHeader.rsv1 = true
	}

	if !c.client && fin && !flate && opcode == opBinary && payloadLength >= c.bw.Size() && len(parts) <= len(c.writev)-1 {
		n, writeErr := c.writeFrameVector(parts, payloadLength)
		if writeErr != nil {
			return n, writeErr
		}
		return n, nil
	}

	err = writeFrameHeader(c.writeHeader, c.bw, c.writeHeaderBuf[:])
	if err != nil {
		return 0, err
	}

	n, err := c.writeFramePartsPayload(parts)
	if err != nil {
		return n, err
	}

	if c.writeHeader.fin {
		err = c.bw.Flush()
		if err != nil {
			return n, fmt.Errorf("failed to flush: %w", err)
		}
	}

	if opcode == opClose {
		c.closeStateMu.Lock()
		c.closeSentErr = fmt.Errorf("sent close frame: %w", net.ErrClosed)
		closeReceived := c.closeReceivedErr != nil
		c.closeStateMu.Unlock()

		if closeReceived && !c.casClosing() {
			c.writeFrameMu.unlock()
			_ = c.close()
		}
	}

	return n, nil
}

func (c *Conn) writeFramePayload(p []byte) (n int, err error) {
	return c.writeFramePartsPayload([][]byte{p})
}

func (c *Conn) writeFramePartsPayload(parts [][]byte) (n int, err error) {
	defer errd.Wrap(&err, "failed to write frame payload")

	if !c.writeHeader.masked {
		for _, part := range parts {
			written, writeErr := c.bw.Write(part)
			n += written
			if writeErr != nil {
				return n, writeErr
			}
		}
		return n, nil
	}

	maskKey := c.writeHeader.maskKey
	for _, part := range parts {
		p := part
		for len(p) > 0 {
			// If the buffer is full, we need to flush.
			if c.bw.Available() == 0 {
				err = c.bw.Flush()
				if err != nil {
					return n, err
				}
			}

			// Start of next write in the buffer.
			i := c.bw.Buffered()

			j := min(len(p), c.bw.Available())

			_, err := c.bw.Write(p[:j])
			if err != nil {
				return n, err
			}

			maskKey = mask(c.writeBuf[i:c.bw.Buffered()], maskKey)

			p = p[j:]
			n += j
		}
	}

	return n, nil
}

func (c *Conn) writeFrameVector(parts [][]byte, payloadLength int) (int, error) {
	if err := c.bw.Flush(); err != nil {
		return 0, fmt.Errorf("failed to flush: %w", err)
	}
	headerLen := frameHeaderBytes(c.writeHeader, c.writevHeader[:])
	c.writev[0] = c.writevHeader[:headerLen]
	for i, part := range parts {
		c.writev[i+1] = part
	}
	buffers := net.Buffers(c.writev[:len(parts)+1])
	n, err := buffers.WriteTo(c.rwc)
	if err != nil {
		return int(n), err
	}
	if n != int64(payloadLength+headerLen) {
		return int(n), io.ErrShortWrite
	}
	return payloadLength, nil
}

// extractBufioWriterBuf grabs the []byte backing a *bufio.Writer
// and returns it.
func extractBufioWriterBuf(bw *bufio.Writer, w io.Writer) []byte {
	var writeBuf []byte
	bw.Reset(util.WriterFunc(func(p2 []byte) (int, error) {
		writeBuf = p2[:cap(p2)]
		return len(p2), nil
	}))

	bw.WriteByte(0)
	bw.Flush()

	bw.Reset(w)

	return writeBuf
}

func (c *Conn) writeError(code StatusCode, err error) {
	// A truncated reason is not reported, because the caller returns err.
	ce, _ := wireCloseError(code, err.Error())
	c.writeClose(ce)
}
