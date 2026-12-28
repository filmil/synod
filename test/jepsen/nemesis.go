// SPDX-License-Identifier: Apache-2.0

package jepsen

import (
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// ProxyMode controls L4 TCP fault injection on a directional NemesisProxy link.
type ProxyMode int

const (
	// ModeHealthy forwards TCP streams transparently (plus any configured delay).
	ModeHealthy ProxyMode = iota
	// ModeCutRST rejects new connections and immediately closes active sockets.
	ModeCutRST
	// ModeBlackhole accepts TCP connections and stalls bytes indefinitely until
	// the link returns to ModeHealthy or is closed (simulating asymmetric hangs
	// or stop-the-world GC pauses).
	ModeBlackhole
)

// NemesisProxy is a transparent L4 TCP fault-injecting relay sitting in front
// of a plaintext or TLS 1.3 mTLS gRPC listener.
type NemesisProxy struct {
	target string
	lis    net.Listener

	mu     sync.Mutex
	mode   ProxyMode
	delay  time.Duration
	conns  map[net.Conn]struct{}
	closed bool
}

// NewNemesisProxy binds an ephemeral loopback TCP listener relaying to target.
//
// Parameters:
//   - t: testing handle used for fatal setup errors and automatic cleanup.
//   - target: upstream host:port address to relay traffic toward.
//
// Returns the active NemesisProxy.
func NewNemesisProxy(t *testing.T, target string) *NemesisProxy {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("nemesis listen: %v", err)
	}
	p := &NemesisProxy{
		target: target,
		lis:    lis,
		mode:   ModeHealthy,
		conns:  make(map[net.Conn]struct{}),
	}
	go p.acceptLoop()
	t.Cleanup(p.Close)
	return p
}

// Addr returns the local 127.0.0.1:port address clients dial to traverse p.
func (p *NemesisProxy) Addr() string {
	return p.lis.Addr().String()
}

// SetMode atomically switches p to mode, immediately closing all active sockets
// when mode is ModeCutRST.
func (p *NemesisProxy) SetMode(mode ProxyMode) {
	p.mu.Lock()
	p.mode = mode
	if mode == ModeCutRST {
		for c := range p.conns {
			_ = c.Close()
			delete(p.conns, c)
		}
	}
	p.mu.Unlock()
}

// SetDelay configures artificial per-chunk latency d injected while forwarding
// in ModeHealthy (0 disables added latency).
func (p *NemesisProxy) SetDelay(d time.Duration) {
	p.mu.Lock()
	p.delay = d
	p.mu.Unlock()
}

// Close shuts down the listener and terminates all relayed connections.
func (p *NemesisProxy) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	for c := range p.conns {
		_ = c.Close()
		delete(p.conns, c)
	}
	p.mu.Unlock()
	_ = p.lis.Close()
}

func (p *NemesisProxy) acceptLoop() {
	for {
		client, err := p.lis.Accept()
		if err != nil {
			return
		}
		go p.handle(client)
	}
}

func (p *NemesisProxy) track(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.mode == ModeCutRST {
		_ = c.Close()
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *NemesisProxy) untrack(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
	_ = c.Close()
}

func (p *NemesisProxy) snapshot() (ProxyMode, time.Duration, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.mode, p.delay, p.closed
}

func (p *NemesisProxy) waitWhileBlackholed() bool {
	for {
		mode, delay, closed := p.snapshot()
		if closed || mode == ModeCutRST {
			return false
		}
		if mode == ModeHealthy {
			if delay > 0 {
				time.Sleep(delay)
			}
			return true
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func (p *NemesisProxy) handle(client net.Conn) {
	if !p.track(client) {
		return
	}
	defer p.untrack(client)

	if !p.waitWhileBlackholed() {
		return
	}

	upstream, err := net.DialTimeout("tcp", p.target, 2*time.Second)
	if err != nil {
		return
	}
	if !p.track(upstream) {
		return
	}
	defer p.untrack(upstream)

	var wg sync.WaitGroup
	wg.Add(2)
	pipe := func(dst, src net.Conn) {
		defer wg.Done()
		buf := make([]byte, 16*1024)
		for {
			n, rerr := src.Read(buf)
			if n > 0 {
				if !p.waitWhileBlackholed() {
					_ = dst.Close()
					_ = src.Close()
					return
				}
				if _, werr := dst.Write(buf[:n]); werr != nil {
					_ = dst.Close()
					_ = src.Close()
					return
				}
			}
			if rerr != nil {
				if rerr == io.EOF {
					if !p.waitWhileBlackholed() {
						_ = dst.Close()
						_ = src.Close()
						return
					}
					if cw, ok := dst.(interface{ CloseWrite() error }); ok {
						_ = cw.CloseWrite()
					} else {
						_ = dst.Close()
					}
					return
				}
				_ = dst.Close()
				_ = src.Close()
				return
			}
		}
	}
	go pipe(upstream, client)
	go pipe(client, upstream)
	wg.Wait()
}

// NemesisMesh manages a full N x N directional matrix of NemesisProxy links so
// tests can inject symmetric split-brains, asymmetric one-way drops, bridge
// topologies, and node isolations between Synod peers.
type NemesisMesh struct {
	size  int
	links [][]*NemesisProxy
}

// NewNemesisMesh builds a directional proxy matrix for targetAddrs (length N).
//
// Parameters:
//   - t: testing handle for lifecycle management.
//   - targetAddrs: slice of N real gRPC listener addresses for nodes 0..N-1.
//
// Returns the initialized NemesisMesh.
func NewNemesisMesh(t *testing.T, targetAddrs []string) *NemesisMesh {
	t.Helper()
	n := len(targetAddrs)
	links := make([][]*NemesisProxy, n)
	for from := 0; from < n; from++ {
		links[from] = make([]*NemesisProxy, n)
		for to := 0; to < n; to++ {
			if from == to {
				continue
			}
			links[from][to] = NewNemesisProxy(t, targetAddrs[to])
		}
	}
	return &NemesisMesh{size: n, links: links}
}

// Link returns the directional NemesisProxy traversed when node from dials node to.
func (m *NemesisMesh) Link(from, to int) *NemesisProxy {
	return m.links[from][to]
}

// Isolate applies mode in both directions between node idx and every other node.
func (m *NemesisMesh) Isolate(idx int, mode ProxyMode) {
	for other := 0; other < m.size; other++ {
		if other == idx {
			continue
		}
		m.links[idx][other].SetMode(mode)
		m.links[other][idx].SetMode(mode)
	}
}

// Partition splits the cluster into two disjoint groups (nodes in sideA versus
// all remaining nodes), applying mode across the cut and healing intra-group links.
func (m *NemesisMesh) Partition(sideA []int, mode ProxyMode) {
	inA := make(map[int]bool, len(sideA))
	for _, id := range sideA {
		inA[id] = true
	}
	for i := 0; i < m.size; i++ {
		for j := 0; j < m.size; j++ {
			if i == j {
				continue
			}
			if inA[i] == inA[j] {
				m.links[i][j].SetMode(ModeHealthy)
			} else {
				m.links[i][j].SetMode(mode)
			}
		}
	}
}

// HealAll restores every directional link to ModeHealthy with zero added delay.
func (m *NemesisMesh) HealAll() {
	for i := 0; i < m.size; i++ {
		for j := 0; j < m.size; j++ {
			if i == j {
				continue
			}
			m.links[i][j].SetDelay(0)
			m.links[i][j].SetMode(ModeHealthy)
		}
	}
}

// SetGlobalDelay applies artificial per-chunk latency d across every link in m.
func (m *NemesisMesh) SetGlobalDelay(d time.Duration) {
	for i := 0; i < m.size; i++ {
		for j := 0; j < m.size; j++ {
			if i == j {
				continue
			}
			m.links[i][j].SetDelay(d)
		}
	}
}
