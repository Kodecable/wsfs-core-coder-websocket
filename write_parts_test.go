//go:build !js

package websocket

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

func TestWritePartsAndCloseClientWire(t *testing.T) {
	client, peer := net.Pipe()
	defer peer.Close()

	c := newConn(connConfig{
		rwc:    client,
		client: true,
		br:     bufio.NewReader(client),
		bw:     bufio.NewWriterSize(client, defaultBufferSize),
	})
	defer c.CloseNow()

	parts := [][]byte{[]byte("abc"), []byte("defgh")}
	before := make([][]byte, len(parts))
	for i := range parts {
		before[i] = append([]byte(nil), parts[i]...)
	}

	w, err := c.Writer(context.Background(), MessageBinary)
	if err != nil {
		t.Fatal(err)
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- w.WritePartsAndClose(parts...)
	}()

	r := bufio.NewReader(peer)
	h, err := readFrameHeader(r, make([]byte, 8))
	if err != nil {
		t.Fatal(err)
	}
	if !h.fin || h.opcode != opBinary || !h.masked {
		t.Fatalf("unexpected header: %+v", h)
	}
	payload := make([]byte, h.payloadLength)
	if _, err := io.ReadFull(r, payload); err != nil {
		t.Fatal(err)
	}
	mask(payload, h.maskKey)
	if got, want := string(payload), "abcdefgh"; got != want {
		t.Fatalf("payload = %q, want %q", got, want)
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	for i := range parts {
		if !bytes.Equal(parts[i], before[i]) {
			t.Fatalf("part %d was modified: got %q, want %q", i, parts[i], before[i])
		}
	}
}

func TestWritePartsAndCloseServerVectorAndFallback(t *testing.T) {
	t.Run("vector", func(t *testing.T) {
		rwc := &recordingRWC{}
		c := newServerTestConn(rwc)
		defer c.CloseNow()

		parts := [][]byte{[]byte("prefix"), bytes.Repeat([]byte("p"), defaultBufferSize)}
		w, err := c.Writer(context.Background(), MessageBinary)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.WritePartsAndClose(parts...); err != nil {
			t.Fatal(err)
		}
		if c.writevHeader[0] == 0 {
			t.Fatal("large server parts message did not use vector write path")
		}
		assertRawBinaryPayload(t, rwc.Bytes(), bytes.Join(parts, nil))
	})

	t.Run("fallback", func(t *testing.T) {
		rwc := &recordingRWC{}
		c := newServerTestConn(rwc)
		defer c.CloseNow()

		parts := make([][]byte, len(c.writev))
		for i := range parts {
			parts[i] = bytes.Repeat([]byte{byte(i)}, 300)
		}
		w, err := c.Writer(context.Background(), MessageBinary)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.WritePartsAndClose(parts...); err != nil {
			t.Fatal(err)
		}
		if c.writevHeader[0] != 0 {
			t.Fatal("message above fixed vector capacity did not use buffered fallback")
		}
		assertRawBinaryPayload(t, rwc.Bytes(), bytes.Join(parts, nil))
	})
}

func TestFrameHeaderBytesMatchesBufferedWriter(t *testing.T) {
	for _, h := range []header{
		{fin: true, opcode: opBinary, payloadLength: 125},
		{fin: true, rsv1: true, opcode: opText, payloadLength: 126},
		{rsv2: true, rsv3: true, opcode: opContinuation, payloadLength: 65536},
		{fin: true, opcode: opBinary, payloadLength: 126, masked: true, maskKey: 0x04030201},
	} {
		var want bytes.Buffer
		w := bufio.NewWriter(&want)
		if err := writeFrameHeader(h, w, make([]byte, maxFrameHeaderSize)); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}

		var got [maxFrameHeaderSize]byte
		n := frameHeaderBytes(h, got[:])
		if !bytes.Equal(got[:n], want.Bytes()) {
			t.Fatalf("header %+#v = %x, want %x", h, got[:n], want.Bytes())
		}
	}
}

func TestWritePartsAndCloseCompressed(t *testing.T) {
	c1, c2 := newWebsocketPair(CompressionNoContextTakeover.opts())
	defer c1.CloseNow()
	defer c2.CloseNow()

	parts := [][]byte{bytes.Repeat([]byte("a"), 128), bytes.Repeat([]byte("b"), 128)}
	w, err := c1.Writer(context.Background(), MessageBinary)
	if err != nil {
		t.Fatal(err)
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- w.WritePartsAndClose(parts...)
	}()

	typ, reader, err := c2.Reader(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if typ != MessageBinary {
		t.Fatalf("message type = %v, want binary", typ)
	}
	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if want := bytes.Join(parts, nil); !bytes.Equal(got, want) {
		t.Fatal("compressed parts message changed payload")
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
}

func TestWritePartsAndCloseInterleavesWithWriteAndWriter(t *testing.T) {
	client, server := newWebsocketPair(nil)
	defer client.CloseNow()
	defer server.CloseNow()

	type wantMessage struct {
		typ MessageType
		p   string
	}
	want := []wantMessage{
		{MessageText, "first"},
		{MessageBinary, "second"},
		{MessageText, "third"},
	}
	readErr := make(chan error, 1)
	go func() {
		for _, want := range want {
			typ, reader, err := server.Reader(context.Background())
			if err != nil {
				readErr <- err
				return
			}
			got, err := io.ReadAll(reader)
			if err != nil {
				readErr <- err
				return
			}
			if typ != want.typ || string(got) != want.p {
				readErr <- errors.New("unexpected message while interleaving writes")
				return
			}
		}
		readErr <- nil
	}()

	w, err := client.Writer(context.Background(), MessageText)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WritePartsAndClose([]byte("fir"), []byte("st")); err != nil {
		t.Fatal(err)
	}
	w, err = client.Writer(context.Background(), MessageBinary)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("second")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := client.Write(context.Background(), MessageText, []byte("third")); err != nil {
		t.Fatal(err)
	}
	if err := <-readErr; err != nil {
		t.Fatal(err)
	}
}

func TestWritePartsAndCloseWaitsForWriter(t *testing.T) {
	client, server := newWebsocketPair(nil)
	defer client.CloseNow()
	defer server.CloseNow()

	readErr := make(chan error, 1)
	go func() {
		for _, want := range []string{"stream", "parts"} {
			_, reader, err := server.Reader(context.Background())
			if err != nil {
				readErr <- err
				return
			}
			got, err := io.ReadAll(reader)
			if err != nil || string(got) != want {
				readErr <- errors.New("unexpected message after writer lock")
				return
			}
		}
		readErr <- nil
	}()

	w, err := client.Writer(context.Background(), MessageBinary)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	_, err = client.Writer(ctx, MessageBinary)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Writer while another writer is open = %v, want deadline exceeded", err)
	}
	if _, err := w.Write([]byte("stream")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w, err = client.Writer(context.Background(), MessageBinary)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WritePartsAndClose([]byte("par"), []byte("ts")); err != nil {
		t.Fatal(err)
	}
	if err := <-readErr; err != nil {
		t.Fatal(err)
	}
}

func TestWriteAndCloseFailureCanAbortWriter(t *testing.T) {
	c := newServerTestConn(failingRWC{})
	defer c.CloseNow()

	w, err := c.Writer(context.Background(), MessageBinary)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteAndClose([]byte("message")); err == nil {
		t.Fatal("WriteAndClose succeeded with a failing connection")
	}
	w.Abort()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	w, err = c.Writer(ctx, MessageBinary)
	if err != nil {
		t.Fatalf("writer lock was not released after abort: %v", err)
	}
	w.Abort()
}

func BenchmarkWritePartsAndClose(b *testing.B) {
	rwc := &recordingRWC{}
	c := newServerTestConn(rwc)
	defer c.CloseNow()
	parts := [][]byte{make([]byte, 16), make([]byte, 16*1024)}
	b.SetBytes(int64(len(parts[0]) + len(parts[1])))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rwc.Reset()
		w, err := c.Writer(context.Background(), MessageBinary)
		if err != nil {
			b.Fatal(err)
		}
		if err := w.WritePartsAndClose(parts...); err != nil {
			b.Fatal(err)
		}
	}
}

func newServerTestConn(rwc io.ReadWriteCloser) *Conn {
	return newConn(connConfig{
		rwc: rwc,
		br:  bufio.NewReader(rwc),
		bw:  bufio.NewWriterSize(rwc, defaultBufferSize),
	})
}

func newWebsocketPair(copts *compressionOptions) (*Conn, *Conn) {
	client, server := net.Pipe()
	return newConn(connConfig{
			rwc:            client,
			client:         true,
			copts:          copts,
			flateThreshold: 1,
			br:             bufio.NewReader(client),
			bw:             bufio.NewWriterSize(client, defaultBufferSize),
		}), newConn(connConfig{
			rwc:            server,
			copts:          copts,
			flateThreshold: 1,
			br:             bufio.NewReader(server),
			bw:             bufio.NewWriterSize(server, defaultBufferSize),
		})
}

func assertRawBinaryPayload(t *testing.T, wire, want []byte) {
	t.Helper()
	r := bufio.NewReader(bytes.NewReader(wire))
	h, err := readFrameHeader(r, make([]byte, 8))
	if err != nil {
		t.Fatal(err)
	}
	if !h.fin || h.opcode != opBinary || h.masked {
		t.Fatalf("unexpected header: %+v", h)
	}
	if h.payloadLength != int64(len(want)) {
		t.Fatalf("payload length = %d, want %d", h.payloadLength, len(want))
	}
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("wire payload differs")
	}
}

type recordingRWC struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (r *recordingRWC) Read([]byte) (int, error) { return 0, io.EOF }

func (r *recordingRWC) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.b.Write(p)
}

func (r *recordingRWC) Close() error { return nil }

func (r *recordingRWC) Bytes() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]byte(nil), r.b.Bytes()...)
}

func (r *recordingRWC) Reset() {
	r.mu.Lock()
	r.b.Reset()
	r.mu.Unlock()
}

type failingRWC struct{}

func (failingRWC) Read([]byte) (int, error) { return 0, io.EOF }

func (failingRWC) Write([]byte) (int, error) { return 0, errors.New("write failed") }

func (failingRWC) Close() error { return nil }
