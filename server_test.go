package corebgp

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestServer(t *testing.T) {
	_, err := NewServer(netip.Addr{})
	assert.Error(t, err)

	_, err = NewServer(netip.MustParseAddr("::1"))
	assert.Error(t, err)

	s, err := NewServer(netip.MustParseAddr("127.0.0.1"))
	assert.NoError(t, err)

	err = s.AddPeer(PeerConfig{}, nil)
	assert.Error(t, err)

	err = s.AddPeer(PeerConfig{
		RemoteAddress: netip.MustParseAddr("127.0.0.2"),
		LocalAS:       64512,
		RemoteAS:      64513,
	}, nil, WithLocalAddress(netip.MustParseAddr("::1")))
	assert.Error(t, err)

	pcIPv4 := PeerConfig{
		RemoteAddress: netip.MustParseAddr("127.0.0.2"),
		LocalAS:       64512,
		RemoteAS:      64513,
	}
	err = s.AddPeer(pcIPv4, nil, WithLocalAddress(netip.MustParseAddr("127.0.0.1")))
	assert.NoError(t, err)
	err = s.AddPeer(pcIPv4, nil, WithLocalAddress(netip.MustParseAddr("127.0.0.1")))
	assert.ErrorIs(t, err, ErrPeerAlreadyExists)

	pcIPv6 := PeerConfig{
		RemoteAddress: netip.MustParseAddr("::2"),
		LocalAS:       64512,
		RemoteAS:      64513,
	}
	err = s.AddPeer(pcIPv6, nil, WithLocalAddress(netip.MustParseAddr("::1")))
	assert.NoError(t, err)
	err = s.AddPeer(pcIPv6, nil, WithLocalAddress(netip.MustParseAddr("::1")))
	assert.ErrorIs(t, err, ErrPeerAlreadyExists)

	pcs := s.ListPeers()
	if assert.Len(t, pcs, 2) {
		var found [2]bool
		for _, pc := range pcs {
			if reflect.DeepEqual(pc, pcIPv4) {
				found[0] = true
			}
			if reflect.DeepEqual(pc, pcIPv6) {
				found[1] = true
			}
		}
		assert.True(t, found[0])
		assert.True(t, found[1])
	}

	err = s.DeletePeer(pcIPv4.RemoteAddress)
	assert.NoError(t, err)
	err = s.DeletePeer(pcIPv4.RemoteAddress)
	assert.ErrorIs(t, err, ErrPeerNotExist)
}

func TestServerServeClosesListenersWhenAlreadyClosed(t *testing.T) {
	s, err := NewServer(netip.MustParseAddr("192.0.2.1"))
	require.NoError(t, err)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	t.Cleanup(func() { _ = lis.Close() })

	s.Close()
	err = s.Serve([]net.Listener{lis})
	assert.ErrorIs(t, err, ErrServerClosed)

	// Re-binding the same port succeeds only if Serve closed the listener.
	rebound, err := net.Listen("tcp", addr)
	require.NoError(t, err, "Serve must close listeners when called after Close")
	_ = rebound.Close()
}

func TestServerWithLoggerRoutesDiagnosticsPerServer(t *testing.T) {
	t.Run("dial control errors are logged once per distinct failure without flooding", func(t *testing.T) {
		var (
			mu       sync.Mutex
			lines    []string
			attempts int
		)
		srv, err := NewServer(netip.MustParseAddr("192.0.2.1"), WithLogger(func(v ...interface{}) {
			mu.Lock()
			lines = append(lines, fmt.Sprint(v...))
			mu.Unlock()
		}))
		require.NoError(t, err)

		sentinel := errors.New("mock bind_interface failure")
		err = srv.AddPeer(PeerConfig{
			RemoteAddress: netip.MustParseAddr("127.0.0.1"),
			LocalAS:       65001,
			RemoteAS:      65002,
		}, newTestSessionPlugin(),
			WithPort(179),
			WithConnectRetryTime(50*time.Millisecond),
			WithIdleHoldTime(20*time.Millisecond),
			WithDialerControl(func(_, _ string, _ syscall.RawConn) error {
				mu.Lock()
				attempts++
				mu.Unlock()
				return sentinel
			}),
		)
		require.NoError(t, err)

		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = srv.Serve(nil)
		}()
		t.Cleanup(func() {
			srv.Close()
			<-done
		})

		require.Eventually(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return attempts >= 4
		}, 3*time.Second, 10*time.Millisecond)

		srv.Close()
		<-done

		mu.Lock()
		defer mu.Unlock()
		dialErrCount := 0
		for _, line := range lines {
			if strings.Contains(line, "FSM-out dial error") && strings.Contains(line, sentinel.Error()) {
				dialErrCount++
			}
		}
		assert.Equal(t, 1, dialErrCount, "repeated identical dial errors must be logged once; got lines: %v", lines)
	})

	t.Run("mismatched ASN logs notification and damping and rejects inbound while damped", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		port := lis.Addr().(*net.TCPAddr).Port

		var (
			mu    sync.Mutex
			lines []string
		)
		srv, err := NewServer(netip.MustParseAddr("192.0.2.1"), WithLogger(func(v ...interface{}) {
			mu.Lock()
			lines = append(lines, fmt.Sprint(v...))
			mu.Unlock()
		}))
		require.NoError(t, err)

		err = srv.AddPeer(PeerConfig{
			RemoteAddress: netip.MustParseAddr("127.0.0.1"),
			LocalAS:       65001,
			RemoteAS:      65002,
		}, newTestSessionPlugin(), WithPassive())
		require.NoError(t, err)

		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = srv.Serve([]net.Listener{lis})
		}()
		t.Cleanup(func() {
			srv.Close()
			<-done
		})

		// Connect with wrong AS (65999 instead of 65002) to trigger Bad Peer AS + damping.
		conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 2*time.Second)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		openMsg, err := newOpenMessage(65999, 30*time.Second, 0xc0000202, []Capability{
			NewMPExtensionsCapability(AFI_IPV4, SAFI_UNICAST),
		})
		require.NoError(t, err)
		rawOpen, err := openMsg.encode()
		require.NoError(t, err)
		_, err = conn.Write(rawOpen)
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			var sawErr, sawDamp bool
			for _, line := range lines {
				if strings.Contains(line, "Bad Peer AS") {
					sawErr = true
				}
				if strings.Contains(line, "damping peer") {
					sawDamp = true
				}
			}
			return sawErr && sawDamp
		}, 3*time.Second, 10*time.Millisecond)

		// Second inbound attempt while damped must be logged once.
		for i := 0; i < 2; i++ {
			c, dialErr := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 2*time.Second)
			require.NoError(t, dialErr)
			_ = c.Close()
		}
		require.Eventually(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			for _, line := range lines {
				if strings.Contains(line, "rejecting inbound connection while peer is damped") {
					return true
				}
			}
			return false
		}, 3*time.Second, 10*time.Millisecond)

		srv.Close()
		<-done

		mu.Lock()
		defer mu.Unlock()
		dampedRejects := 0
		for _, line := range lines {
			if strings.Contains(line, "rejecting inbound connection while peer is damped") {
				dampedRejects++
			}
		}
		assert.Equal(t, 1, dampedRejects, "damped inbound rejection must be logged once per hold-down")
	})

	t.Run("unknown inbound peer is logged to server logger", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		port := lis.Addr().(*net.TCPAddr).Port

		var (
			mu    sync.Mutex
			lines []string
		)
		srv, err := NewServer(netip.MustParseAddr("192.0.2.1"), WithLogger(func(v ...interface{}) {
			mu.Lock()
			lines = append(lines, fmt.Sprint(v...))
			mu.Unlock()
		}))
		require.NoError(t, err)

		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = srv.Serve([]net.Listener{lis})
		}()
		t.Cleanup(func() {
			srv.Close()
			<-done
		})

		conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 2*time.Second)
		require.NoError(t, err)
		_ = conn.Close()

		require.Eventually(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			for _, line := range lines {
				if strings.Contains(line, "rejecting inbound connection from unknown peer") {
					return true
				}
			}
			return false
		}, 3*time.Second, 10*time.Millisecond)
	})
}
