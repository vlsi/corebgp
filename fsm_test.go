package corebgp

import (
	"errors"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"testing"
	"time"
)

type testSessionPlugin struct {
	establishedCh chan UpdateMessageWriter
	closedCh      chan struct{}
	updatesCh     chan []byte
}

func newTestSessionPlugin() *testSessionPlugin {
	return &testSessionPlugin{
		establishedCh: make(chan UpdateMessageWriter, 8),
		closedCh:      make(chan struct{}, 8),
		updatesCh:     make(chan []byte, 16),
	}
}

func (p *testSessionPlugin) GetCapabilities(_ PeerConfig) []Capability {
	return []Capability{NewMPExtensionsCapability(AFI_IPV4, SAFI_UNICAST)}
}

func (p *testSessionPlugin) OnOpenMessage(_ PeerConfig, _ netip.Addr, _ []Capability) *Notification {
	return nil
}

func (p *testSessionPlugin) OnEstablished(_ PeerConfig, writer UpdateMessageWriter) UpdateMessageHandler {
	p.establishedCh <- writer
	return func(_ PeerConfig, b []byte) *Notification {
		cp := append([]byte(nil), b...)
		select {
		case p.updatesCh <- cp:
		default:
		}
		return nil
	}
}

func (p *testSessionPlugin) OnClose(_ PeerConfig) {
	p.closedCh <- struct{}{}
}

func startPassiveTestServer(t *testing.T, port int) (*Server, int, *testSessionPlugin, func()) {
	t.Helper()
	return startPassiveTestServerWithHoldTime(t, port, 30)
}

func startPassiveTestServerWithHoldTime(t *testing.T, port int, holdTime uint16) (*Server, int, *testSessionPlugin, func()) {
	t.Helper()
	lis, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		t.Fatalf("listen passive peer: %v", err)
	}
	actualPort := lis.Addr().(*net.TCPAddr).Port

	srv, err := NewServer(netip.MustParseAddr("192.0.2.2"))
	if err != nil {
		lis.Close()
		t.Fatalf("NewServer passive: %v", err)
	}
	plugin := newTestSessionPlugin()
	err = srv.AddPeer(PeerConfig{
		RemoteAddress: netip.MustParseAddr("127.0.0.1"),
		LocalAS:       65002,
		RemoteAS:      65001,
	}, plugin, WithPassive(), WithHoldTime(holdTime))
	if err != nil {
		lis.Close()
		t.Fatalf("AddPeer passive: %v", err)
	}

	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- srv.Serve([]net.Listener{lis})
	}()

	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			done := make(chan struct{})
			go func() {
				srv.Close()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Errorf("passive Server.Close() timed out")
				return
			}
			if serveErr := <-serveErrCh; !errors.Is(serveErr, ErrServerClosed) {
				t.Errorf("passive Serve() = %v, want %v", serveErr, ErrServerClosed)
			}
		})
	}
	t.Cleanup(stop)
	return srv, actualPort, plugin, stop
}

func startActiveTestServer(t *testing.T, remotePort int) (*Server, *testSessionPlugin, func()) {
	t.Helper()
	return startActiveTestServerWithHoldTime(t, remotePort, 30)
}

func startActiveTestServerWithHoldTime(t *testing.T, remotePort int, holdTime uint16) (*Server, *testSessionPlugin, func()) {
	t.Helper()
	srv, err := NewServer(netip.MustParseAddr("192.0.2.1"))
	if err != nil {
		t.Fatalf("NewServer active: %v", err)
	}
	plugin := newTestSessionPlugin()
	err = srv.AddPeer(PeerConfig{
		RemoteAddress: netip.MustParseAddr("127.0.0.1"),
		LocalAS:       65001,
		RemoteAS:      65002,
	}, plugin,
		WithPort(remotePort),
		WithHoldTime(holdTime),
		WithConnectRetryTime(100*time.Millisecond),
		WithIdleHoldTime(20*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("AddPeer active: %v", err)
	}

	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- srv.Serve(nil)
	}()

	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			done := make(chan struct{})
			go func() {
				srv.Close()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Errorf("active Server.Close() timed out")
				return
			}
			if serveErr := <-serveErrCh; !errors.Is(serveErr, ErrServerClosed) {
				t.Errorf("active Serve() = %v, want %v", serveErr, ErrServerClosed)
			}
		})
	}
	t.Cleanup(stop)
	return srv, plugin, stop
}

func waitEstablished(t *testing.T, ch <-chan UpdateMessageWriter) UpdateMessageWriter {
	t.Helper()
	select {
	case w := <-ch:
		return w
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for peer to reach Established")
		return nil
	}
}

func waitClosed(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for peer OnClose")
	}
}

// Reconnecting an outbound FSM after sending an UPDATE must wait for the
// previous session's keepalive manager goroutine to exit before openSent
// mutates f.holdTime, f.keepAliveInterval, and f.keepAliveTimer.
func TestFSMReconnectSynchronizesKeepAliveManager(t *testing.T) {
	_, port, _, stopPassive1 := startPassiveTestServer(t, 0)
	_, activePlugin, stopActive := startActiveTestServer(t, port)

	writer1 := waitEstablished(t, activePlugin.establishedCh)
	// Sending an UPDATE triggers resetKATimerCh so the keepalive manager reads
	// f.holdTime, f.keepAliveTimer, and f.keepAliveInterval.
	if err := writer1.WriteUpdate([]byte{0, 0, 0, 0}); err != nil {
		t.Fatalf("first WriteUpdate: %v", err)
	}

	stopPassive1()
	waitClosed(t, activePlugin.closedCh)

	_, _, _, stopPassive2 := startPassiveTestServer(t, port)
	writer2 := waitEstablished(t, activePlugin.establishedCh)
	if err := writer2.WriteUpdate([]byte{0, 0, 0, 0}); err != nil {
		t.Fatalf("second WriteUpdate after reconnect: %v", err)
	}

	stopActive()
	waitClosed(t, activePlugin.closedCh)
	stopPassive2()
}

// Closing a server while writers concurrently call WriteUpdate must unblock
// writers and finish Server.Close() without hanging.
func TestFSMCloseWithConcurrentWriteUpdate(t *testing.T) {
	_, port, _, stopPassive := startPassiveTestServer(t, 0)
	_, activePlugin, stopActive := startActiveTestServer(t, port)

	writer := waitEstablished(t, activePlugin.establishedCh)

	stopWriters := make(chan struct{})
	wroteCh := make(chan struct{}, 1)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopWriters:
					return
				default:
					if err := writer.WriteUpdate([]byte{0, 0, 0, 0}); err != nil {
						return
					}
					select {
					case wroteCh <- struct{}{}:
					default:
					}
				}
			}
		}()
	}

	select {
	case <-wroteCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for concurrent WriteUpdate to start")
	}
	stopActive()
	close(stopWriters)
	waitClosed(t, activePlugin.closedCh)

	writersDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(writersDone)
	}()
	select {
	case <-writersDone:
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent WriteUpdate goroutines did not exit after Server.Close()")
	}

	stopPassive()
}

func waitUpdate(t *testing.T, ch <-chan []byte) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for UPDATE message")
	}
}

// Negotiating a zero HoldTime from either side (or both) must not panic in
// openConfirm, established, WriteUpdate, or session teardown (RFC 4271 8.2.2).
func TestFSMHoldTimeZero(t *testing.T) {
	cases := []struct {
		name            string
		activeHoldTime  uint16
		passiveHoldTime uint16
	}{
		{name: "active_zero", activeHoldTime: 0, passiveHoldTime: 30},
		{name: "passive_zero", activeHoldTime: 30, passiveHoldTime: 0},
		{name: "both_zero", activeHoldTime: 0, passiveHoldTime: 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, port, passivePlugin, stopPassive := startPassiveTestServerWithHoldTime(t, 0, tc.passiveHoldTime)
			_, activePlugin, stopActive := startActiveTestServerWithHoldTime(t, port, tc.activeHoldTime)

			activeWriter := waitEstablished(t, activePlugin.establishedCh)
			passiveWriter := waitEstablished(t, passivePlugin.establishedCh)

			if err := activeWriter.WriteUpdate([]byte{0, 0, 0, 0}); err != nil {
				t.Fatalf("active WriteUpdate: %v", err)
			}
			waitUpdate(t, passivePlugin.updatesCh)

			if err := passiveWriter.WriteUpdate([]byte{0, 0, 0, 0}); err != nil {
				t.Fatalf("passive WriteUpdate: %v", err)
			}
			waitUpdate(t, activePlugin.updatesCh)

			stopActive()
			waitClosed(t, activePlugin.closedCh)
			waitClosed(t, passivePlugin.closedCh)
			stopPassive()
		})
	}
}

// Repeated reconnects across non-zero and zero negotiated hold times must stop
// and reinitialize timers cleanly without panics or races.
func TestFSMRepeatedReconnectAcrossHoldTimes(t *testing.T) {
	holdTimes := []uint16{30, 0, 30, 0}

	_, port, passivePlugin, stopPassive := startPassiveTestServerWithHoldTime(t, 0, holdTimes[0])
	_, activePlugin, stopActive := startActiveTestServerWithHoldTime(t, port, 30)

	for i, ht := range holdTimes {
		if i > 0 {
			_, _, passivePlugin, stopPassive = startPassiveTestServerWithHoldTime(t, port, ht)
		}
		activeWriter := waitEstablished(t, activePlugin.establishedCh)
		passiveWriter := waitEstablished(t, passivePlugin.establishedCh)

		if err := activeWriter.WriteUpdate([]byte{0, 0, 0, 0}); err != nil {
			t.Fatalf("cycle %d (holdTime=%d) active WriteUpdate: %v", i, ht, err)
		}
		waitUpdate(t, passivePlugin.updatesCh)

		if err := passiveWriter.WriteUpdate([]byte{0, 0, 0, 0}); err != nil {
			t.Fatalf("cycle %d (holdTime=%d) passive WriteUpdate: %v", i, ht, err)
		}
		waitUpdate(t, activePlugin.updatesCh)

		stopPassive()
		waitClosed(t, activePlugin.closedCh)
		waitClosed(t, passivePlugin.closedCh)
	}

	stopActive()
}

// Leaving openConfirm before reaching Established when negotiated HoldTime is 0
// must stop nil timers cleanly without panicking.
func TestFSMOpenConfirmAbortWithHoldTimeZero(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen raw peer: %v", err)
	}
	defer lis.Close()
	port := lis.Addr().(*net.TCPAddr).Port

	peerDone := make(chan error, 1)
	go func() {
		conn, acceptErr := lis.Accept()
		if acceptErr != nil {
			peerDone <- acceptErr
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

		// Read the active peer's OPEN message.
		header := make([]byte, headerLength)
		if _, readErr := readFull(conn, header); readErr != nil {
			peerDone <- readErr
			return
		}
		bodyLen := int(header[16])<<8 | int(header[17]) - headerLength
		body := make([]byte, bodyLen)
		if _, readErr := readFull(conn, body); readErr != nil {
			peerDone <- readErr
			return
		}

		// Reply with a valid OPEN carrying HoldTime=0, then wait for the active
		// peer's KEEPALIVE (which proves it transitioned to openConfirm) and
		// close the connection without sending our KEEPALIVE.
		openMsg, err := newOpenMessage(65002, 0, 0xc0000202, []Capability{
			NewMPExtensionsCapability(AFI_IPV4, SAFI_UNICAST),
		})
		if err != nil {
			peerDone <- err
			return
		}
		rawOpen, err := openMsg.encode()
		if err != nil {
			peerDone <- err
			return
		}
		if _, writeErr := conn.Write(rawOpen); writeErr != nil {
			peerDone <- writeErr
			return
		}
		if _, readErr := readFull(conn, header); readErr != nil {
			peerDone <- readErr
			return
		}
		peerDone <- nil
	}()

	_, _, stopActive := startActiveTestServerWithHoldTime(t, port, 30)

	select {
	case peerErr := <-peerDone:
		if peerErr != nil {
			t.Fatalf("raw peer handshake failed: %v", peerErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for raw peer OPEN/KEEPALIVE exchange")
	}

	stopActive()
}

func readFull(conn net.Conn, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := conn.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}
