//go:build !js

package websocket

import (
	"net"
	"testing"
)

func TestBufferOptions(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	c1 := newConn(connConfig{
		rwc:            client,
		client:         true,
		br:             getBufioReaderSize(client, 1024),
		bw:             getBufioWriterSize(client, 8192),
		readBufPooled:  false,
		writeBufPooled: false,
		flateThreshold: 0,
	})
	c2 := newConn(connConfig{
		rwc:            server,
		br:             getBufioReaderSize(server, 2048),
		bw:             getBufioWriterSize(server, 16384),
		readBufPooled:  false,
		writeBufPooled: false,
		flateThreshold: 0,
	})
	defer c1.CloseNow()
	defer c2.CloseNow()

	if got := c1.br.Size(); got != 1024 {
		t.Fatalf("client read buffer size = %d, want 1024", got)
	}
	if got := c1.bw.Size(); got != 8192 {
		t.Fatalf("client write buffer size = %d, want 8192", got)
	}
	if got := c2.br.Size(); got != 2048 {
		t.Fatalf("server read buffer size = %d, want 2048", got)
	}
	if got := c2.bw.Size(); got != 16384 {
		t.Fatalf("server write buffer size = %d, want 16384", got)
	}
}

func TestUseDefaultBufferPool(t *testing.T) {
	for _, test := range []struct {
		size int
		want bool
	}{
		{size: -1, want: true},
		{size: 0, want: true},
		{size: defaultBufferSize, want: false},
		{size: 8192, want: false},
	} {
		if got := useDefaultBufferPool(test.size); got != test.want {
			t.Errorf("useDefaultBufferPool(%d) = %v, want %v", test.size, got, test.want)
		}
	}
}
