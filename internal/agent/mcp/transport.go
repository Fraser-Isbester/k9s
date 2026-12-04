// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package mcp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"
)

// maxMessage bounds one message: large manifests travel as arguments.
const maxMessage = 16 << 20

// Transport carries messages, one JSON document each, between the two sides.
type Transport interface {
	// Read returns the next message, or io.EOF once the peer is gone.
	Read() ([]byte, error)
	// Write sends a message. It is safe to call from several goroutines.
	Write(msg []byte) error
	// Close ends the transport: the peer reads io.EOF.
	Close() error
}

// lines is a transport of newline-delimited JSON over a reader and a writer.
type lines struct {
	br *bufio.Reader

	wmx sync.Mutex
	w   io.Writer

	closers []io.Closer
	once    sync.Once
	err     error
}

// NewStdio returns a transport that reads messages from r and writes them to
// w, one per line. Closing it closes the given closers, if any.
func NewStdio(r io.Reader, w io.Writer, closers ...io.Closer) Transport {
	return &lines{br: bufio.NewReaderSize(r, 64<<10), w: w, closers: closers}
}

// Read implements Transport.
func (l *lines) Read() ([]byte, error) {
	for {
		var msg []byte
		for {
			part, more, err := l.br.ReadLine()
			if err != nil {
				if errors.Is(err, io.EOF) && len(bytes.TrimSpace(msg)) > 0 {
					return bytes.TrimSpace(msg), nil
				}

				return nil, err
			}
			msg = append(msg, part...)
			if len(msg) > maxMessage {
				return nil, fmt.Errorf("message is larger than %d bytes", maxMessage)
			}
			if !more {
				break
			}
		}
		if msg = bytes.TrimSpace(msg); len(msg) > 0 {
			return msg, nil
		}
	}
}

// Write implements Transport.
func (l *lines) Write(msg []byte) error {
	if bytes.ContainsRune(msg, '\n') {
		return errors.New("a message must not hold a newline")
	}
	l.wmx.Lock()
	defer l.wmx.Unlock()

	_, err := l.w.Write(append(append(make([]byte, 0, len(msg)+1), msg...), '\n'))

	return err
}

// Close implements Transport.
func (l *lines) Close() error {
	l.once.Do(func() {
		for _, c := range l.closers {
			l.err = errors.Join(l.err, c.Close())
		}
	})

	return l.err
}

// Pipe returns the two ends of an in-memory transport: what one writes, the
// other reads. Closing an end makes the other read io.EOF.
func Pipe() (a, b Transport) {
	ar, bw := io.Pipe()
	br, aw := io.Pipe()

	return NewStdio(ar, aw, aw, ar), NewStdio(br, bw, bw, br)
}
