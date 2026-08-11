package websocket

import "io"

// MessageWriter writes one WebSocket message.
//
// Write writes a non-final fragment. WriteAndClose and WritePartsAndClose
// write the final fragment and release the writer for the next message.
type MessageWriter interface {
	io.WriteCloser

	WriteAndClose(p []byte) error
	WritePartsAndClose(parts ...[]byte) error
	Abort()
}
