//go:build !js

package websocket

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"sync"
	"testing"
)

func TestWriteBinaryPartsClientWire(t *testing.T) {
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

	errCh := make(chan error, 1)
	go func() {
		errCh <- c.WriteBinaryParts(context.Background(), parts...)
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

func TestWriteBinaryPartsServerVectorAndFallback(t *testing.T) {
	t.Run("vector", func(t *testing.T) {
		rwc := &recordingRWC{}
		c := newServerTestConn(rwc)
		defer c.CloseNow()

		parts := [][]byte{[]byte("prefix"), bytes.Repeat([]byte("p"), defaultBufferSize)}
		if err := c.WriteBinaryParts(context.Background(), parts...); err != nil {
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
		if err := c.WriteBinaryParts(context.Background(), parts...); err != nil {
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

func TestWriteBinaryPartsCompressed(t *testing.T) {
	c1, c2 := newWebsocketPair(CompressionNoContextTakeover.opts())
	defer c1.CloseNow()
	defer c2.CloseNow()

	parts := [][]byte{bytes.Repeat([]byte("a"), 128), bytes.Repeat([]byte("b"), 128)}
	errCh := make(chan error, 1)
	go func() {
		errCh <- c1.WriteBinaryParts(context.Background(), parts...)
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

func BenchmarkWriteBinaryParts(b *testing.B) {
	rwc := &recordingRWC{}
	c := newServerTestConn(rwc)
	defer c.CloseNow()
	parts := [][]byte{make([]byte, 16), make([]byte, 16*1024)}
	b.SetBytes(int64(len(parts[0]) + len(parts[1])))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rwc.Reset()
		if err := c.WriteBinaryParts(context.Background(), parts...); err != nil {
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
