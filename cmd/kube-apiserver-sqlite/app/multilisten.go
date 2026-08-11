package app

import (
	"errors"
	"net"
	"sync"
)

// multiListener fans in Accept() from several underlying per-interface
// net.Listeners into one net.Listener. It exists because
// options.SecureServingOptions only ever dials a single BindAddress itself,
// but already lets a caller pre-supply its own Listener instead (see ApplyTo
// in staging/src/k8s.io/apiserver/pkg/server/options/serving.go) — so binding
// multiple specific interfaces needs no change to staging/apiserver at all,
// just something that satisfies net.Listener on top of N real listeners.
type multiListener struct {
	listeners []net.Listener
	conns     chan acceptResult
	closeOnce sync.Once
	closed    chan struct{}
}

type acceptResult struct {
	conn net.Conn
	err  error
}

func newMultiListener(listeners []net.Listener) *multiListener {
	m := &multiListener{
		listeners: listeners,
		conns:     make(chan acceptResult),
		closed:    make(chan struct{}),
	}
	for _, ln := range listeners {
		go m.acceptLoop(ln)
	}
	return m
}

func (m *multiListener) acceptLoop(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		select {
		case m.conns <- acceptResult{conn, err}:
		case <-m.closed:
			if conn != nil {
				conn.Close()
			}
			return
		}
		if err != nil {
			return
		}
	}
}

func (m *multiListener) Accept() (net.Conn, error) {
	select {
	case r := <-m.conns:
		return r.conn, r.err
	case <-m.closed:
		return nil, errors.New("multiListener: use of closed network connection")
	}
}

func (m *multiListener) Close() error {
	var firstErr error
	m.closeOnce.Do(func() {
		close(m.closed)
		for _, ln := range m.listeners {
			if err := ln.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	})
	return firstErr
}

// Addr reports the first listener's address. ApplyTo (serving.go) only
// consults this to type-assert *net.TCPAddr and recover BindPort/BindAddress
// for logging/self-signed-cert purposes — it has no bearing on which
// interfaces are actually served, so any one of the real listeners works.
func (m *multiListener) Addr() net.Addr {
	return m.listeners[0].Addr()
}
