package corebgp

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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

// TestNoDirectConnWriteOutsideHelper enforces that every TCP write on a BGP
// connection in package corebgp goes through (*fsm).writeRawLocked so deadlines,
// serialization, and write-error teardown apply uniformly.
func TestNoDirectConnWriteOutsideHelper(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read package dir: %v", err)
	}
	fset := token.NewFileSet()
	var violations []string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Clean(name), nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			if fn.Name.Name == "writeRawLocked" {
				continue
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || sel.Sel.Name != "Write" {
					return true
				}
				if isConnExpr(sel.X) {
					pos := fset.Position(call.Pos())
					violations = append(violations, pos.String()+" in "+fn.Name.Name)
				}
				return true
			})
		}
	}
	if len(violations) > 0 {
		t.Fatalf("direct conn.Write calls outside writeRawLocked:\n%s", strings.Join(violations, "\n"))
	}
}

func isConnExpr(expr ast.Expr) bool {
	switch x := expr.(type) {
	case *ast.Ident:
		return strings.Contains(strings.ToLower(x.Name), "conn")
	case *ast.SelectorExpr:
		return strings.Contains(strings.ToLower(x.Sel.Name), "conn")
	default:
		return false
	}
}

func handshakeRawPeer(t *testing.T, conn net.Conn, remoteAS uint32, holdTime uint16) {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	header := make([]byte, headerLength)
	if _, err := readFull(conn, header); err != nil {
		t.Fatalf("read active OPEN header: %v", err)
	}
	bodyLen := int(header[16])<<8 | int(header[17]) - headerLength
	body := make([]byte, bodyLen)
	if _, err := readFull(conn, body); err != nil {
		t.Fatalf("read active OPEN body: %v", err)
	}
	openMsg, err := newOpenMessage(remoteAS, time.Duration(holdTime)*time.Second, 0xc0000202, []Capability{
		NewMPExtensionsCapability(AFI_IPV4, SAFI_UNICAST),
	})
	if err != nil {
		t.Fatalf("newOpenMessage: %v", err)
	}
	rawOpen, err := openMsg.encode()
	if err != nil {
		t.Fatalf("encode OPEN: %v", err)
	}
	if _, err := conn.Write(rawOpen); err != nil {
		t.Fatalf("write OPEN: %v", err)
	}
	// Read active peer's KEEPALIVE.
	if _, err := readFull(conn, header); err != nil {
		t.Fatalf("read active KEEPALIVE: %v", err)
	}
	if header[18] != keepAliveMessageType {
		t.Fatalf("expected KEEPALIVE type %d, got %d", keepAliveMessageType, header[18])
	}
	// Reply with KEEPALIVE to reach Established.
	ka, err := (keepAliveMessage{}).encode()
	if err != nil {
		t.Fatalf("encode KEEPALIVE: %v", err)
	}
	if _, err := conn.Write(ka); err != nil {
		t.Fatalf("write KEEPALIVE: %v", err)
	}
	_ = conn.SetDeadline(time.Time{})
}

func fillWriteBufferUntilBlocked(writer UpdateMessageWriter) (blockedCh <-chan struct{}, errCh <-chan error) {
	blocked := make(chan struct{})
	done := make(chan error, 1)
	payload := make([]byte, 4000)
	go func() {
		var once sync.Once
		for {
			timer := time.AfterFunc(100*time.Millisecond, func() {
				once.Do(func() { close(blocked) })
			})
			err := writer.WriteUpdate(payload)
			timer.Stop()
			if err != nil {
				once.Do(func() { close(blocked) })
				done <- err
				return
			}
		}
	}()
	return blocked, done
}

func TestFSMStalledPeerCloseAndTeardown(t *testing.T) {
	t.Run("Server.Close completes promptly when stalled peer has holdTime=0", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer lis.Close()
		port := lis.Addr().(*net.TCPAddr).Port

		var peerConn net.Conn
		handshook := make(chan struct{})
		go func() {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}
			peerConn = conn
			handshakeRawPeer(t, conn, 65002, 0)
			close(handshook)
		}()
		t.Cleanup(func() {
			if peerConn != nil {
				_ = peerConn.Close()
			}
		})

		srv, activePlugin, _ := startActiveTestServerWithHoldTime(t, port, 0)
		writer := waitEstablished(t, activePlugin.establishedCh)
		<-handshook

		blockedCh, writeErrCh := fillWriteBufferUntilBlocked(writer)
		select {
		case <-blockedCh:
		case <-time.After(5 * time.Second):
			t.Fatal("WriteUpdate did not block on stalled peer")
		}

		closeDone := make(chan struct{})
		go func() {
			srv.Close()
			close(closeDone)
		}()
		select {
		case <-closeDone:
		case <-time.After(2 * time.Second):
			if peerConn != nil {
				_ = peerConn.Close()
			}
			<-closeDone
			t.Fatal("Server.Close() hung >2s on stalled peer with holdTime=0")
		}
		waitClosed(t, activePlugin.closedCh)
		if err := <-writeErrCh; err == nil {
			t.Fatal("expected WriteUpdate error after Server.Close()")
		}
	})

	t.Run("stalled peer with holdTime=3s disconnects on HoldTimer without Close", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer lis.Close()
		port := lis.Addr().(*net.TCPAddr).Port

		var peerConn net.Conn
		handshook := make(chan struct{})
		go func() {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}
			peerConn = conn
			handshakeRawPeer(t, conn, 65002, 3)
			close(handshook)
		}()
		t.Cleanup(func() {
			if peerConn != nil {
				_ = peerConn.Close()
			}
		})

		_, activePlugin, stopActive := startActiveTestServerWithHoldTime(t, port, 3)
		writer := waitEstablished(t, activePlugin.establishedCh)
		<-handshook

		blockedCh, _ := fillWriteBufferUntilBlocked(writer)
		select {
		case <-blockedCh:
		case <-time.After(5 * time.Second):
			t.Fatal("WriteUpdate did not block on stalled peer")
		}

		select {
		case <-activePlugin.closedCh:
		case <-time.After(5 * time.Second):
			if peerConn != nil {
				_ = peerConn.Close()
			}
			t.Fatal("OnClose did not fire after 3s hold time expired on stalled peer")
		}
		stopActive()
	})

	t.Run("stalled peer sending malformed header tears down promptly", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer lis.Close()
		port := lis.Addr().(*net.TCPAddr).Port

		peerConnCh := make(chan net.Conn, 1)
		go func() {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}
			handshakeRawPeer(t, conn, 65002, 0)
			peerConnCh <- conn
		}()

		_, activePlugin, stopActive := startActiveTestServerWithHoldTime(t, port, 0)
		writer := waitEstablished(t, activePlugin.establishedCh)
		peerConn := <-peerConnCh
		t.Cleanup(func() { _ = peerConn.Close() })

		blockedCh, _ := fillWriteBufferUntilBlocked(writer)
		select {
		case <-blockedCh:
		case <-time.After(5 * time.Second):
			t.Fatal("WriteUpdate did not block on stalled peer")
		}

		bad := make([]byte, 19)
		bad[17] = 19
		bad[18] = keepAliveMessageType
		if _, err := peerConn.Write(bad); err != nil {
			t.Fatalf("write malformed header: %v", err)
		}

		select {
		case <-activePlugin.closedCh:
		case <-time.After(2 * time.Second):
			_ = peerConn.Close()
			t.Fatal("OnClose did not fire promptly after malformed header from stalled peer")
		}
		stopActive()
	})

	t.Run("stalled peer sending duplicate OPEN tears down promptly", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer lis.Close()
		port := lis.Addr().(*net.TCPAddr).Port

		peerConnCh := make(chan net.Conn, 1)
		go func() {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}
			handshakeRawPeer(t, conn, 65002, 0)
			peerConnCh <- conn
		}()

		_, activePlugin, stopActive := startActiveTestServerWithHoldTime(t, port, 0)
		writer := waitEstablished(t, activePlugin.establishedCh)
		peerConn := <-peerConnCh
		t.Cleanup(func() { _ = peerConn.Close() })

		blockedCh, _ := fillWriteBufferUntilBlocked(writer)
		select {
		case <-blockedCh:
		case <-time.After(5 * time.Second):
			t.Fatal("WriteUpdate did not block on stalled peer")
		}

		dupOpen, err := newOpenMessage(65002, 0, 0xc0000202, nil)
		if err != nil {
			t.Fatalf("newOpenMessage: %v", err)
		}
		raw, err := dupOpen.encode()
		if err != nil {
			t.Fatalf("encode OPEN: %v", err)
		}
		if _, err := peerConn.Write(raw); err != nil {
			t.Fatalf("write duplicate OPEN: %v", err)
		}

		select {
		case <-activePlugin.closedCh:
		case <-time.After(2 * time.Second):
			_ = peerConn.Close()
			t.Fatal("OnClose did not fire promptly after duplicate OPEN from stalled peer")
		}
		stopActive()
	})
}

type failingWriteConn struct {
	net.Conn
	failAfter int
	writes    int
	mu        sync.Mutex
	postErr   int
	failed    bool
	writeErr  error
}

func (c *failingWriteConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	c.writes++
	if c.failed {
		c.postErr++
		err := c.writeErr
		c.mu.Unlock()
		return 0, err
	}
	if c.writes > c.failAfter {
		c.failed = true
		err := c.writeErr
		c.mu.Unlock()
		// Simulate partial write before error (Property 4).
		return 3, err
	}
	c.mu.Unlock()
	return c.Conn.Write(p)
}

func TestFSMWriteUpdateErrorTearsDownAndWritesNothingMore(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	fc := &failingWriteConn{
		Conn:      c1,
		failAfter: 0,
		writeErr:  os.ErrDeadlineExceeded,
	}

	plugin := newTestSessionPlugin()
	p := newPeer(PeerConfig{
		RemoteAddress: netip.MustParseAddr("127.0.0.1"),
		LocalAS:       65001,
		RemoteAS:      65002,
	}, 0xc0000201, plugin, defaultPeerOptions())
	f := newFSM(p, fc, p.transitionCh[out], p.errorCh[out])
	f.holdTime = 0
	f.startReading()

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = f.established()
	}()

	writer := waitEstablished(t, plugin.establishedCh)
	err := writer.WriteUpdate([]byte{0, 0, 0, 0})
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("WriteUpdate() = %v, want %v", err, os.ErrDeadlineExceeded)
	}

	select {
	case <-plugin.closedCh:
	case <-time.After(2 * time.Second):
		f.stop()
		_ = c2.Close()
		<-done
		t.Fatal("OnClose did not fire after WriteUpdate error")
	}

	<-done
	fc.mu.Lock()
	postErr := fc.postErr
	fc.mu.Unlock()
	if postErr != 0 {
		t.Fatalf("wrote %d times after partial write error, want 0", postErr)
	}
}

func TestFSMSendHoldTimeAndControls(t *testing.T) {
	t.Run("negative send hold time is rejected", func(t *testing.T) {
		srv, err := NewServer(netip.MustParseAddr("192.0.2.1"))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		err = srv.AddPeer(PeerConfig{
			RemoteAddress: netip.MustParseAddr("127.0.0.1"),
			LocalAS:       65001,
			RemoteAS:      65002,
		}, newTestSessionPlugin(), WithSendHoldTime(-time.Second))
		if err == nil {
			t.Fatal("expected error for negative WithSendHoldTime")
		}
	})

	t.Run("default sendWriteTimeout follows RFC 9687 max(8m, 2*holdTime)", func(t *testing.T) {
		p := newPeer(PeerConfig{
			RemoteAddress: netip.MustParseAddr("127.0.0.1"),
			LocalAS:       65001,
			RemoteAS:      65002,
		}, 0xc0000201, newTestSessionPlugin(), defaultPeerOptions())
		f := newFSM(p, nil, p.transitionCh[out], p.errorCh[out])
		f.holdTime = 0
		if got := f.sendWriteTimeout(); got != 8*time.Minute {
			t.Fatalf("sendWriteTimeout(hold=0) = %v, want %v", got, 8*time.Minute)
		}
		f.holdTime = 90 * time.Second
		if got := f.sendWriteTimeout(); got != 8*time.Minute {
			t.Fatalf("sendWriteTimeout(hold=90s) = %v, want %v", got, 8*time.Minute)
		}
		f.holdTime = 5 * time.Minute
		if got := f.sendWriteTimeout(); got != 10*time.Minute {
			t.Fatalf("sendWriteTimeout(hold=5m) = %v, want %v", got, 10*time.Minute)
		}
	})

	t.Run("stalled peer with holdTime=0 tears down when SendHoldTime expires", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer lis.Close()
		port := lis.Addr().(*net.TCPAddr).Port

		peerConnCh := make(chan net.Conn, 1)
		go func() {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}
			handshakeRawPeer(t, conn, 65002, 0)
			peerConnCh <- conn
		}()

		srv, err := NewServer(netip.MustParseAddr("192.0.2.1"))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		plugin := newTestSessionPlugin()
		err = srv.AddPeer(PeerConfig{
			RemoteAddress: netip.MustParseAddr("127.0.0.1"),
			LocalAS:       65001,
			RemoteAS:      65002,
		}, plugin,
			WithPort(port),
			WithHoldTime(0),
			WithSendHoldTime(200*time.Millisecond),
			WithConnectRetryTime(100*time.Millisecond),
			WithIdleHoldTime(500*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("AddPeer: %v", err)
		}
		serveDone := make(chan error, 1)
		go func() { serveDone <- srv.Serve(nil) }()
		t.Cleanup(func() {
			srv.Close()
			<-serveDone
		})

		writer := waitEstablished(t, plugin.establishedCh)
		peerConn := <-peerConnCh
		t.Cleanup(func() { _ = peerConn.Close() })

		_, writeErrCh := fillWriteBufferUntilBlocked(writer)
		select {
		case err := <-writeErrCh:
			if !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("WriteUpdate() = %v, want %v", err, os.ErrDeadlineExceeded)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("WriteUpdate did not time out on SendHoldTime")
		}
		waitClosed(t, plugin.closedCh)
	})

	t.Run("stalled peer with bad length header tears down promptly", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer lis.Close()
		port := lis.Addr().(*net.TCPAddr).Port

		peerConnCh := make(chan net.Conn, 1)
		go func() {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}
			handshakeRawPeer(t, conn, 65002, 0)
			peerConnCh <- conn
		}()

		_, activePlugin, stopActive := startActiveTestServerWithHoldTime(t, port, 0)
		writer := waitEstablished(t, activePlugin.establishedCh)
		peerConn := <-peerConnCh
		t.Cleanup(func() { _ = peerConn.Close() })

		blockedCh, _ := fillWriteBufferUntilBlocked(writer)
		select {
		case <-blockedCh:
		case <-time.After(5 * time.Second):
			t.Fatal("WriteUpdate did not block on stalled peer")
		}

		// Valid marker, invalid message length = 10 (< 19).
		bad := make([]byte, 19)
		for i := 0; i < 16; i++ {
			bad[i] = 0xFF
		}
		bad[17] = 10
		bad[18] = keepAliveMessageType
		if _, err := peerConn.Write(bad); err != nil {
			t.Fatalf("write bad length header: %v", err)
		}

		select {
		case <-activePlugin.closedCh:
		case <-time.After(2 * time.Second):
			_ = peerConn.Close()
			t.Fatal("OnClose did not fire promptly after bad length header from stalled peer")
		}
		stopActive()
	})

	t.Run("handler Notification on stalled pipe tears down promptly", func(t *testing.T) {
		c1, c2 := net.Pipe()
		defer c1.Close()
		defer c2.Close()

		plugin := &notifOnUpdatePlugin{
			establishedCh: make(chan UpdateMessageWriter, 1),
			closedCh:      make(chan struct{}, 1),
		}
		p := newPeer(PeerConfig{
			RemoteAddress: netip.MustParseAddr("127.0.0.1"),
			LocalAS:       65001,
			RemoteAS:      65002,
		}, 0xc0000201, plugin, defaultPeerOptions())
		f := newFSM(p, c1, p.transitionCh[out], p.errorCh[out])
		f.holdTime = 0
		f.startReading()

		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = f.established()
		}()

		<-plugin.establishedCh
		// Peer sends an UPDATE while never reading from c2, so sending the
		// handler's NOTIFICATION blocks until shutdownWriteTimeout.
		pkt := prependHeader([]byte{0, 0, 0, 0}, updateMessageType)
		if _, err := c2.Write(pkt); err != nil {
			t.Fatalf("write UPDATE: %v", err)
		}

		select {
		case <-plugin.closedCh:
		case <-time.After(2 * time.Second):
			f.stop()
			_ = c2.Close()
			t.Fatal("OnClose did not fire promptly when handler returned Notification on stalled pipe")
		}
		<-done
	})

	t.Run("slow reading peer within SendHoldTime keeps session established", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer lis.Close()
		port := lis.Addr().(*net.TCPAddr).Port

		peerConnCh := make(chan net.Conn, 1)
		go func() {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}
			handshakeRawPeer(t, conn, 65002, 3)
			peerConnCh <- conn
		}()

		srv, err := NewServer(netip.MustParseAddr("192.0.2.1"))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		plugin := newTestSessionPlugin()
		err = srv.AddPeer(PeerConfig{
			RemoteAddress: netip.MustParseAddr("127.0.0.1"),
			LocalAS:       65001,
			RemoteAS:      65002,
		}, plugin,
			WithPort(port),
			WithHoldTime(3),
			WithSendHoldTime(2*time.Second),
			WithConnectRetryTime(100*time.Millisecond),
			WithIdleHoldTime(50*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("AddPeer: %v", err)
		}
		serveDone := make(chan error, 1)
		go func() { serveDone <- srv.Serve(nil) }()
		t.Cleanup(func() {
			srv.Close()
			<-serveDone
		})

		writer := waitEstablished(t, plugin.establishedCh)
		peerConn := <-peerConnCh
		t.Cleanup(func() { _ = peerConn.Close() })

		// Block writes temporarily, then pause 250ms before draining so the slow
		// peer exercises a blocked WriteUpdate that completes well within
		// SendHoldTime (2s).
		payload := make([]byte, 4000)
		writeDone := make(chan error, 1)
		const totalUpdates = 600
		go func() {
			for i := 0; i < totalUpdates; i++ {
				if err := writer.WriteUpdate(payload); err != nil {
					writeDone <- err
					return
				}
			}
			writeDone <- nil
		}()

		time.Sleep(250 * time.Millisecond)

		ka, _ := (keepAliveMessage{}).encode()
		_, _ = peerConn.Write(ka)
		hdr := make([]byte, headerLength)
		body := make([]byte, maxMessageLength)
		receivedUpdates := 0
		_ = peerConn.SetReadDeadline(time.Now().Add(5 * time.Second))
		for receivedUpdates < totalUpdates {
			if _, err := readFull(peerConn, hdr); err != nil {
				t.Fatalf("slow peer read header after %d updates: %v", receivedUpdates, err)
			}
			bodyLen := int(hdr[16])<<8 | int(hdr[17]) - headerLength
			if bodyLen > 0 {
				if _, err := readFull(peerConn, body[:bodyLen]); err != nil {
					t.Fatalf("slow peer read body: %v", err)
				}
			}
			if hdr[18] == updateMessageType {
				receivedUpdates++
			}
		}
		if err := <-writeDone; err != nil {
			t.Fatalf("WriteUpdate failed on slow reading peer: %v", err)
		}
		select {
		case <-plugin.closedCh:
			t.Fatal("slow reading peer unexpectedly closed")
		default:
		}
	})

	t.Run("healthy sibling peer receives Cease promptly alongside stalled peer", func(t *testing.T) {
		healthyLis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen healthy: %v", err)
		}
		defer healthyLis.Close()
		healthyPort := healthyLis.Addr().(*net.TCPAddr).Port

		healthyConnCh := make(chan net.Conn, 1)
		go func() {
			conn, acceptErr := healthyLis.Accept()
			if acceptErr != nil {
				return
			}
			handshakeRawPeer(t, conn, 65003, 30)
			healthyConnCh <- conn
		}()

		srv, err := NewServer(netip.MustParseAddr("192.0.2.1"))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}

		// Register 8 passive stalled peers (net.Pipe) alongside 1 healthy TCP
		// peer so sequential peer stop would exceed the 2s Server.Close()
		// budget 100% of the time (8 * 500ms = 4s) regardless of map order,
		// while concurrent stop finishes in ~500ms and sends Cease promptly.
		const numStalled = 8
		stalledPlugins := make([]*testSessionPlugin, numStalled)
		stalledAddrs := make([]netip.Addr, numStalled)
		for i := 0; i < numStalled; i++ {
			stalledPlugins[i] = newTestSessionPlugin()
			stalledAddrs[i] = netip.AddrFrom4([4]byte{192, 0, 2, byte(10 + i)})
			if err := srv.AddPeer(PeerConfig{
				RemoteAddress: stalledAddrs[i],
				LocalAS:       65001,
				RemoteAS:      uint32(65100 + i),
			}, stalledPlugins[i], WithPassive(), WithHoldTime(0), WithIdleHoldTime(20*time.Millisecond)); err != nil {
				t.Fatalf("AddPeer stalled[%d]: %v", i, err)
			}
		}

		healthyPlugin := newTestSessionPlugin()
		if err := srv.AddPeer(PeerConfig{
			RemoteAddress: netip.MustParseAddr("127.0.0.1"),
			LocalAS:       65001,
			RemoteAS:      65003,
		}, healthyPlugin, WithPort(healthyPort), WithHoldTime(30), WithConnectRetryTime(100*time.Millisecond), WithIdleHoldTime(20*time.Millisecond)); err != nil {
			t.Fatalf("AddPeer healthy: %v", err)
		}

		serveDone := make(chan error, 1)
		go func() { serveDone <- srv.Serve(nil) }()

		waitEstablished(t, healthyPlugin.establishedCh)
		healthyConn := <-healthyConnCh
		t.Cleanup(func() { _ = healthyConn.Close() })

		// Establish and stall all 8 passive peers on unbuffered net.Pipe().
		for i := 0; i < numStalled; i++ {
			c1, c2 := net.Pipe()
			t.Cleanup(func() {
				_ = c1.Close()
				_ = c2.Close()
			})
			srv.mu.Lock()
			p := srv.peers[stalledAddrs[i].String()]
			srv.mu.Unlock()
			p.incomingConnection(c1)
			handshakeRawPeer(t, c2, uint32(65100+i), 0)

			w := waitEstablished(t, stalledPlugins[i].establishedCh)
			blockedCh, _ := fillWriteBufferUntilBlocked(w)
			<-blockedCh
		}

		closeStart := time.Now()
		closeDone := make(chan struct{})
		go func() {
			srv.Close()
			<-serveDone
			close(closeDone)
		}()

		// Healthy peer must receive NOTIFICATION Cease before the stalled
		// peers' shutdownWriteTimeout (500ms) elapses.
		_ = healthyConn.SetReadDeadline(time.Now().Add(400 * time.Millisecond))
		hdr := make([]byte, headerLength)
		for {
			if _, err := readFull(healthyConn, hdr); err != nil {
				t.Fatalf("read from healthy peer (want Cease in <400ms): %v", err)
			}
			bodyLen := int(hdr[16])<<8 | int(hdr[17]) - headerLength
			body := make([]byte, bodyLen)
			if bodyLen > 0 {
				if _, err := readFull(healthyConn, body); err != nil {
					t.Fatalf("read body from healthy peer: %v", err)
				}
			}
			if hdr[18] == notificationMessageType {
				if len(body) < 2 || body[0] != NOTIF_CODE_CEASE {
					t.Fatalf("healthy peer notification code = %v, want Cease (%d)", body, NOTIF_CODE_CEASE)
				}
				if elapsed := time.Since(closeStart); elapsed >= 400*time.Millisecond {
					t.Fatalf("healthy peer received Cease in %v, want < 400ms (shutdownWriteTimeout is %v)", elapsed, shutdownWriteTimeout)
				}
				break
			}
		}

		select {
		case <-closeDone:
			if elapsed := time.Since(closeStart); elapsed > 2*time.Second {
				t.Fatalf("Server.Close() took %v, want <= 2s (concurrent stop of %d stalled peers)", elapsed, numStalled)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("Server.Close() hung >2s across %d stalled peers", numStalled)
		}
	})
}

type notifOnUpdatePlugin struct {
	establishedCh chan UpdateMessageWriter
	closedCh      chan struct{}
}

func (p *notifOnUpdatePlugin) GetCapabilities(_ PeerConfig) []Capability { return nil }
func (p *notifOnUpdatePlugin) OnOpenMessage(_ PeerConfig, _ netip.Addr, _ []Capability) *Notification {
	return nil
}
func (p *notifOnUpdatePlugin) OnEstablished(_ PeerConfig, w UpdateMessageWriter) UpdateMessageHandler {
	p.establishedCh <- w
	return func(_ PeerConfig, _ []byte) *Notification {
		return newNotification(NOTIF_CODE_UPDATE_MESSAGE_ERR, NOTIF_SUBCODE_MALFORMED_ATTR_LIST, nil)
	}
}
func (p *notifOnUpdatePlugin) OnClose(_ PeerConfig) {
	p.closedCh <- struct{}{}
}

func TestFSMSimultaneousOpenCollisionRaceFree(t *testing.T) {
	cases := []struct {
		name     string
		localID  string
		remoteID string
	}{
		{name: "local_dominant", localID: "192.0.2.20", remoteID: "192.0.2.10"},
		{name: "remote_dominant", localID: "192.0.2.10", remoteID: "192.0.2.20"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for iter := 0; iter < 5; iter++ {
				lisA, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatalf("listen A: %v", err)
				}
				portA := lisA.Addr().(*net.TCPAddr).Port

				lisB, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					lisA.Close()
					t.Fatalf("listen B: %v", err)
				}
				portB := lisB.Addr().(*net.TCPAddr).Port

				srvA, err := NewServer(netip.MustParseAddr(tc.localID))
				if err != nil {
					t.Fatalf("NewServer A: %v", err)
				}
				srvB, err := NewServer(netip.MustParseAddr(tc.remoteID))
				if err != nil {
					t.Fatalf("NewServer B: %v", err)
				}

				pluginA := newTestSessionPlugin()
				pluginB := newTestSessionPlugin()
				if err := srvA.AddPeer(PeerConfig{
					RemoteAddress: netip.MustParseAddr("127.0.0.1"),
					LocalAS:       65001,
					RemoteAS:      65002,
				}, pluginA,
					WithPort(portB),
					WithHoldTime(30),
					WithConnectRetryTime(100*time.Millisecond),
					WithIdleHoldTime(20*time.Millisecond),
				); err != nil {
					t.Fatalf("AddPeer A: %v", err)
				}
				if err := srvB.AddPeer(PeerConfig{
					RemoteAddress: netip.MustParseAddr("127.0.0.1"),
					LocalAS:       65002,
					RemoteAS:      65001,
				}, pluginB,
					WithPort(portA),
					WithHoldTime(30),
					WithConnectRetryTime(100*time.Millisecond),
					WithIdleHoldTime(20*time.Millisecond),
				); err != nil {
					t.Fatalf("AddPeer B: %v", err)
				}

				doneA := make(chan error, 1)
				doneB := make(chan error, 1)
				go func() { doneA <- srvA.Serve([]net.Listener{lisA}) }()
				go func() { doneB <- srvB.Serve([]net.Listener{lisB}) }()

				waitEstablished(t, pluginA.establishedCh)
				waitEstablished(t, pluginB.establishedCh)

				srvA.Close()
				srvB.Close()
				<-doneA
				<-doneB
			}
		})
	}
}

func TestFSMOpenSentAbortPaths(t *testing.T) {
	cases := []struct {
		name      string
		peerReply func(t *testing.T, conn net.Conn)
	}{
		{
			name: "tcp_eof_before_open",
			peerReply: func(t *testing.T, conn net.Conn) {
				_ = conn.Close()
			},
		},
		{
			name: "peer_notification_in_openSent",
			peerReply: func(t *testing.T, conn net.Conn) {
				n := newNotification(NOTIF_CODE_CEASE, 0, nil)
				raw, err := n.encode()
				if err != nil {
					t.Errorf("encode NOTIFICATION: %v", err)
					return
				}
				_, _ = conn.Write(raw)
			},
		},
		{
			name: "unexpected_keepalive_in_openSent",
			peerReply: func(t *testing.T, conn net.Conn) {
				ka, err := (keepAliveMessage{}).encode()
				if err != nil {
					t.Errorf("encode KEEPALIVE: %v", err)
					return
				}
				_, _ = conn.Write(ka)
			},
		},
		{
			name: "invalid_asn_open_in_openSent",
			peerReply: func(t *testing.T, conn net.Conn) {
				o, err := newOpenMessage(65999, 30*time.Second, 0xc0000202, []Capability{
					NewMPExtensionsCapability(AFI_IPV4, SAFI_UNICAST),
				})
				if err != nil {
					t.Errorf("newOpenMessage: %v", err)
					return
				}
				raw, err := o.encode()
				if err != nil {
					t.Errorf("encode OPEN: %v", err)
					return
				}
				_, _ = conn.Write(raw)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c1, c2 := net.Pipe()
			defer c1.Close()
			defer c2.Close()

			p := newPeer(PeerConfig{
				RemoteAddress: netip.MustParseAddr("127.0.0.1"),
				LocalAS:       65001,
				RemoteAS:      65002,
			}, 0xc0000201, newTestSessionPlugin(), defaultPeerOptions())
			f := newFSM(p, c1, p.transitionCh[out], p.errorCh[out])
			f.holdTimer = time.NewTimer(longHoldTime)
			f.startReading()

			go tc.peerReply(t, c2)

			to, err := f.openSent()
			if err == nil {
				t.Fatalf("openSent() error = nil, want non-nil for %s", tc.name)
			}
			if to == openConfirmState {
				t.Fatalf("openSent() state = %s, want non-openConfirmState", to)
			}
			if f.holdTimer != nil {
				t.Fatalf("holdTimer not cleared on openSent abort")
			}
			if f.keepAliveTimer != nil {
				t.Fatalf("keepAliveTimer not cleared on openSent abort")
			}
			if f.hasConn() {
				t.Fatalf("conn not cleaned up on openSent abort")
			}
		})
	}
}

// Verifies that established() waits for the keepalive manager goroutine to exit
// before stopKeepAliveTimer() runs, so a late reset cannot re-arm a stopped timer.
func TestFSMEstablishedWaitsForKeepAliveManagerBeforeStoppingTimer(t *testing.T) {
	for iter := 0; iter < 50; iter++ {
		c1, c2 := net.Pipe()
		// Drain peer reads so WriteUpdate completes rapidly.
		readDone := make(chan struct{})
		go func() {
			defer close(readDone)
			buf := make([]byte, 4096)
			for {
				if _, err := c2.Read(buf); err != nil {
					return
				}
			}
		}()

		plugin := newTestSessionPlugin()
		p := newPeer(PeerConfig{
			RemoteAddress: netip.MustParseAddr("127.0.0.1"),
			LocalAS:       65001,
			RemoteAS:      65002,
		}, 0xc0000201, plugin, defaultPeerOptions())
		f := newFSM(p, c1, p.transitionCh[out], p.errorCh[out])
		f.holdTime = 30 * time.Millisecond
		f.keepAliveInterval = 10 * time.Millisecond
		kaTimer := time.NewTimer(time.Hour)
		f.keepAliveTimer = kaTimer
		f.holdTimer = time.NewTimer(time.Hour)
		f.startReading()

		estDone := make(chan struct{})
		go func() {
			defer close(estDone)
			_, _ = f.established()
		}()

		writer := waitEstablished(t, plugin.establishedCh)
		for i := 0; i < 4; i++ {
			_ = writer.WriteUpdate([]byte{0, 0, 0, 0})
		}

		// Trigger exit while keepalive manager may still be processing a reset.
		_ = c2.Close()
		<-estDone
		<-readDone
		_ = c1.Close()

		// After established() returns, kaTimer must remain stopped and never fire.
		select {
		case <-kaTimer.C:
			t.Fatalf("iteration %d: keepAliveTimer fired after established() returned (keepalive manager outlived teardown)", iter)
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func TestFSMStaleUpdateWriterCannotWriteToReconnectedSession(t *testing.T) {
	c1a, c1b := net.Pipe()
	defer c1a.Close()
	defer c1b.Close()

	plugin := newTestSessionPlugin()
	p := newPeer(PeerConfig{
		RemoteAddress: netip.MustParseAddr("127.0.0.1"),
		LocalAS:       65001,
		RemoteAS:      65002,
	}, 0xc0000201, plugin, defaultPeerOptions())
	f := newFSM(p, c1a, p.transitionCh[out], p.errorCh[out])
	f.holdTime = 0
	f.startReading()

	est1Done := make(chan struct{})
	go func() {
		defer close(est1Done)
		_, _ = f.established()
	}()

	writer1 := waitEstablished(t, plugin.establishedCh)

	// Tear down session 1 cleanly.
	_ = c1b.Close()
	<-est1Done

	// Reconnect the reused *fsm onto a brand-new session 2 connection.
	c2a, c2b := net.Pipe()
	defer c2a.Close()
	defer c2b.Close()
	f.setConn(c2a)

	// Model a goroutine that already passed the unlocked `<-u.closeCh` check
	// during session 1 and was preempted before acquiring f.writeMu: its
	// closeCh check did not fire, yet it still holds session 1's writerCloseCh.
	w1 := writer1.(*updateMessageWriter)
	preemptedWriter1 := &updateMessageWriter{
		f:              w1.f,
		resetKATimerCh: make(chan struct{}, 1),
		closeCh:        make(chan struct{}),
		timeout:        w1.timeout,
	}

	assertNoBytesOnConn2 := func(label string, fn func() error) {
		t.Helper()
		readDone := make(chan int, 1)
		go func() {
			_ = c2b.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
			buf := make([]byte, 64)
			n, _ := c2b.Read(buf)
			readDone <- n
		}()

		err := fn()
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("%s: WriteUpdate() = %v, want %v", label, err, io.ErrClosedPipe)
		}
		if n := <-readDone; n != 0 {
			t.Fatalf("%s: wrote %d bytes onto session 2 conn, want 0", label, n)
		}
	}

	// Session 2 has a live conn (e.g. openSent/openConfirm) with no active writer yet.
	assertNoBytesOnConn2("session 2 pre-established", func() error {
		return preemptedWriter1.WriteUpdate([]byte{0, 0, 0, 0})
	})

	// Session 2 reaches established() with its own writer2.
	f.startReading()
	est2Done := make(chan struct{})
	go func() {
		defer close(est2Done)
		_, _ = f.established()
	}()
	writer2 := waitEstablished(t, plugin.establishedCh)

	assertNoBytesOnConn2("session 2 established", func() error {
		return preemptedWriter1.WriteUpdate([]byte{0, 0, 0, 0})
	})

	// Positive control: session 2's own writer2 still writes normally.
	s2ReadDone := make(chan int, 1)
	go func() {
		_ = c2b.SetReadDeadline(time.Now().Add(2 * time.Second))
		buf := make([]byte, 64)
		n, _ := c2b.Read(buf)
		s2ReadDone <- n
	}()
	if err := writer2.WriteUpdate([]byte{0, 0, 0, 0}); err != nil {
		t.Fatalf("session 2 writer2.WriteUpdate() = %v, want nil", err)
	}
	if n := <-s2ReadDone; n == 0 {
		t.Fatal("session 2 writer2 wrote 0 bytes, want UPDATE packet")
	}

	_ = c2b.Close()
	<-est2Done
}

type blockingPartialErrorConn struct {
	net.Conn
	startedCh chan struct{}
	releaseCh chan struct{}
	mu        sync.Mutex
	writes    int
}

func (c *blockingPartialErrorConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	c.writes++
	n := c.writes
	c.mu.Unlock()
	if n == 1 {
		close(c.startedCh)
		<-c.releaseCh
		return 3, os.ErrDeadlineExceeded
	}
	return len(b), nil
}

func TestFSMWriteErrorDuringTeardownStillBlocksNotificationWrite(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	bc := &blockingPartialErrorConn{
		Conn:      c1,
		startedCh: make(chan struct{}),
		releaseCh: make(chan struct{}),
	}

	plugin := newTestSessionPlugin()
	p := newPeer(PeerConfig{
		RemoteAddress: netip.MustParseAddr("127.0.0.1"),
		LocalAS:       65001,
		RemoteAS:      65002,
	}, 0xc0000201, plugin, defaultPeerOptions())
	f := newFSM(p, bc, p.transitionCh[out], p.errorCh[out])
	f.holdTime = 0
	f.startReading()

	estDone := make(chan struct{})
	go func() {
		defer close(estDone)
		defer close(f.doneCh)
		_, _ = f.established()
	}()

	writer := waitEstablished(t, plugin.establishedCh)

	writeDone := make(chan error, 1)
	go func() {
		writeDone <- writer.WriteUpdate([]byte{0, 0, 0, 0})
	}()
	<-bc.startedCh

	// Trigger concurrent stop() (clears f.writerCloseCh = nil and sets
	// teardownDeadline in the future, causing established() to call
	// sendNotification(Cease) and block on writeMu).
	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		f.stop()
	}()
	// Wait deterministically until stop() has closed f.closeCh (strictly after
	// closeWriterLocked) and established() has entered sendNotification ->
	// beginWriteTeardown before releasing the in-flight WriteUpdate.
	<-f.closeCh
	teardownDeadline := time.Now().Add(2 * time.Second)
	for {
		f.connMu.Lock()
		teardown := f.writeTeardown
		f.connMu.Unlock()
		if teardown {
			break
		}
		if time.Now().After(teardownDeadline) {
			t.Fatal("timed out waiting for established() to enter beginWriteTeardown")
		}
		time.Sleep(time.Millisecond)
	}

	// Let the in-flight WriteUpdate return a partial-write error.
	close(bc.releaseCh)

	if err := <-writeDone; !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("WriteUpdate() = %v, want %v", err, os.ErrDeadlineExceeded)
	}

	<-estDone
	<-stopDone
	_ = c2.Close()

	bc.mu.Lock()
	writes := bc.writes
	bc.mu.Unlock()
	if writes != 1 {
		t.Fatalf("conn.Write called %d times, want 1 (must not write NOTIFICATION onto partial UPDATE frame)", writes)
	}
}

func TestFSMConnectClosesLateDialConnOnStop(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	plugin := newTestSessionPlugin()
	p := newPeer(PeerConfig{
		RemoteAddress: netip.MustParseAddr("127.0.0.1"),
		LocalAS:       65001,
		RemoteAS:      65002,
	}, 0xc0000201, plugin, defaultPeerOptions())
	f := newFSM(p, nil, p.transitionCh[out], p.errorCh[out])
	f.dialResultCh = make(chan *dialResult, 1)
	f.connectRetryTimer = time.NewTimer(time.Hour)
	defer f.connectRetryTimer.Stop()
	f.cancelDialFn = func() {
		// Simulate dialPeer succeeding right as stop() cancels the dial context.
		f.dialResultCh <- &dialResult{conn: c1}
	}
	close(f.closeCh)

	if state := f.connect(); state != disabledState {
		t.Fatalf("connect() = %v, want %v", state, disabledState)
	}

	_ = c2.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 1)
	if _, err := c2.Read(buf); !errors.Is(err, io.EOF) {
		t.Fatalf("peer end read = %v, want %v (late dial conn must be closed)", err, io.EOF)
	}
}
