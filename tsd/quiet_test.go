package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestIsNetDown(t *testing.T) {
	err := &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept4", errnoNetDown)}
	if !isNetDown(err) {
		t.Errorf("isNetDown(%v) = false", err)
	}
	if isNetDown(net.ErrClosed) || isNetDown(nil) {
		t.Error("isNetDown is true for an unrelated error")
	}
}

func TestNetGate(t *testing.T) {
	g := newNetGate()
	if g.isQuiet() || !g.wait(nil) {
		t.Fatal("a new gate is closed")
	}
	g.down("first")
	g.down("second")
	if !g.isQuiet() || g.why() != "first" {
		t.Fatalf("quiet %v, why %q", g.isQuiet(), g.why())
	}
	select {
	case <-g.tripped:
	default:
		t.Fatal("the supervisor was not told")
	}
	select {
	case <-g.tripped:
		t.Fatal("the supervisor was told twice")
	default:
	}

	stop := make(chan struct{})
	close(stop)
	if g.wait(stop) {
		t.Fatal("wait returned true although stopped")
	}
	passed := make(chan bool)
	go func() { passed <- g.wait(nil) }()
	select {
	case <-passed:
		t.Fatal("wait returned while the gate was closed")
	case <-time.After(50 * time.Millisecond):
	}
	g.up()
	if !<-passed {
		t.Fatal("wait returned false after the gate opened")
	}

	var none *netGate
	none.down("x")
	if none.isQuiet() || !none.wait(nil) {
		t.Fatal("a nil gate is closed")
	}
}

// quickQuiet shortens the quiet period's timing for a test.
func quickQuiet(t *testing.T) {
	poll, minimum, wake, jump, noRoute, sample := quietPoll, quietMin, quietAfterWake, quietJump, quietNoRoute, sampleNetwork
	quietPoll, quietMin, quietAfterWake, quietJump, quietNoRoute = 20*time.Millisecond, 60*time.Millisecond, 100*time.Millisecond, 150*time.Millisecond, time.Hour
	t.Cleanup(func() {
		quietPoll, quietMin, quietAfterWake, quietJump, quietNoRoute, sampleNetwork = poll, minimum, wake, jump, noRoute, sample
	})
}

type logLines struct {
	mu    sync.Mutex
	lines []string
}

func (l *logLines) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *logLines) has(sub string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range l.lines {
		if strings.Contains(line, sub) {
			return true
		}
	}
	return false
}

func TestWaitForNetworkNeedsAStableRoute(t *testing.T) {
	quickQuiet(t)
	// No address, then an address without a route, then a route whose
	// address still changes once, then stable.
	seq := []netSample{
		{desc: "no address"},
		{desc: "192.168.1.5, no default route", hasAddr: true},
		{desc: "192.168.1.5, no default route", hasAddr: true},
		{desc: "192.168.1.5 via 192.168.1.1", ok: true, hasAddr: true},
		{desc: "192.168.1.6 via 192.168.1.1", ok: true, hasAddr: true},
	}
	var calls atomic.Int32
	sampleNetwork = func() netSample {
		n := int(calls.Add(1)) - 1
		return seq[min(n, len(seq)-1)]
	}
	var log logLines
	start := time.Now()
	if !waitForNetwork(context.Background(), log.logf) {
		t.Fatal("waitForNetwork gave up")
	}
	// Four samples before the stable one, which is then seen three times.
	if got := calls.Load(); got != 7 {
		t.Errorf("looked at the network %d times, want 7", got)
	}
	if time.Since(start) < quietMin {
		t.Errorf("returned after %v, before the minimum of %v", time.Since(start), quietMin)
	}
	for _, want := range []string{"rest: the network is not ready (no address)", "rest: the network is not ready (192.168.1.5, no default route)", "rest: the network has been stable"} {
		if !log.has(want) {
			t.Errorf("log lacks %q: %q", want, log.lines)
		}
	}
}

func TestWaitForNetworkIsQuietFirst(t *testing.T) {
	quickQuiet(t)
	quietMin = 300 * time.Millisecond
	var first atomic.Int64
	start := time.Now()
	sampleNetwork = func() netSample {
		first.CompareAndSwap(0, int64(time.Since(start)))
		return netSample{desc: "10.0.0.2 via 10.0.0.1", ok: true, hasAddr: true}
	}
	if !waitForNetwork(context.Background(), t.Logf) {
		t.Fatal("waitForNetwork gave up")
	}
	if d := time.Duration(first.Load()); d < quietMin {
		t.Errorf("looked at the network after %v, before the minimum of %v", d, quietMin)
	}
}

func TestWaitForNetworkStopsWithContext(t *testing.T) {
	quickQuiet(t)
	sampleNetwork = func() netSample { return netSample{desc: "no address"} }
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if waitForNetwork(ctx, t.Logf) {
		t.Fatal("waitForNetwork reported a network")
	}
}

func TestWaitForNetworkWithoutRouteGivesUpWaiting(t *testing.T) {
	quickQuiet(t)
	quietNoRoute = 200 * time.Millisecond
	sampleNetwork = func() netSample { return netSample{desc: "203.0.113.7, no default route", hasAddr: true} }
	var log logLines
	if !waitForNetwork(context.Background(), log.logf) {
		t.Fatal("waitForNetwork gave up")
	}
	if !log.has("carrying on without one") {
		t.Errorf("log: %q", log.lines)
	}
}

// failingListener fails its first Accept with errno 163, as a PS5 socket does
// when the network goes away.
type failingListener struct {
	net.Listener
	failed atomic.Bool
}

func (l *failingListener) Accept() (net.Conn, error) {
	if l.failed.CompareAndSwap(false, true) {
		return nil, &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept4", errnoNetDown)}
	}
	return l.Listener.Accept()
}

func TestListenerWaitsAtTheGate(t *testing.T) {
	var log logLines
	ln, err := listenResilient("tcp", "127.0.0.1:0", log.logf)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	gate := newNetGate()
	ln.gate = gate
	var announced atomic.Bool
	ln.onReopen = func() { announced.Store(true) }
	ln.ln = &failingListener{Listener: ln.ln}

	accepted := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			c.Close()
		}
		accepted <- err
	}()
	select {
	case <-gate.tripped:
	case <-time.After(2 * time.Second):
		t.Fatal("the gate was not closed by errno 163")
	}
	time.Sleep(400 * time.Millisecond) // longer than the first reopen delay
	if log.has("reopened") {
		t.Fatal("the listener reopened while the gate was closed")
	}

	gate.up()
	deadline := time.Now().Add(3 * time.Second)
	for !log.has("reopened") {
		if time.Now().After(deadline) {
			t.Fatalf("not reopened after the gate opened: %q", log.lines)
		}
		time.Sleep(20 * time.Millisecond)
	}
	c, err := net.Dial("tcp", ln.addr)
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	if err := <-accepted; err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if announced.Load() {
		t.Error("onReopen (rebind) was called after a quiet period")
	}
}

func TestListenerClosedWhileQuiet(t *testing.T) {
	ln, err := listenResilient("tcp", "127.0.0.1:0", t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	ln.gate = newNetGate()
	ln.ln = &failingListener{Listener: ln.ln}
	accepted := make(chan error, 1)
	go func() {
		_, err := ln.Accept()
		accepted <- err
	}()
	<-ln.gate.tripped
	ln.Close()
	select {
	case err := <-accepted:
		if err != net.ErrClosed {
			t.Errorf("Accept: %v, want net.ErrClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Accept did not return after Close")
	}
}

func TestDNSPickerIsSilentWhileQuiet(t *testing.T) {
	gate := newNetGate()
	probed := false
	p := &dnsPicker{
		logf:       t.Logf,
		candidates: func() []string { return []string{"127.0.0.1:53"} },
		probe:      func(context.Context, string) bool { probed = true; return false },
		gate:       gate,
	}
	gate.down("test")
	if _, err := p.dial(context.Background(), "udp", "ignored:53"); err != errNetQuiet {
		t.Errorf("dial: %v, want errNetQuiet", err)
	}
	if probed {
		t.Error("a DNS server was probed while quiet")
	}
}

// TestTailscaleStopsAndStartsAgain runs the real tsnet through what the
// supervisor does around rest mode. It needs no network, but tsnet tries to
// reach its servers, so it only runs when asked.
func TestTailscaleStopsAndStartsAgain(t *testing.T) {
	if os.Getenv("PS5TS_RESTART_TEST") == "" {
		t.Skip("set PS5TS_RESTART_TEST=1 to run")
	}
	quickQuiet(t)
	sampleNetwork = func() netSample { return netSample{desc: "10.0.0.2 via 10.0.0.1", ok: true, hasAddr: true} }
	oldDir := dataDir
	dataDir = t.TempDir()
	t.Cleanup(func() { dataDir = oldDir })

	var log logLines
	logf := func(format string, args ...any) {
		log.logf(format, args...)
		t.Logf(format, args...)
	}
	d := &daemon{cfg: defaultConfig(), logf: logf, debug: openDebugLog(dataDir+"/debug.log", 1<<20), gate: newNetGate(), tailnetWeb: newTailnetListener()}
	d.fwd = newForwarder(d.dialTailnet, logf)
	d.srv = d.newServer()
	if err := d.srv.Start(); err != nil {
		t.Fatal(err)
	}
	var err error
	if d.lc, err = d.srv.LocalClient(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d.startSession(ctx)
	go d.superviseNetwork(ctx)
	first := d.currentServer()

	for round := 1; round <= 2; round++ {
		before := d.currentServer()
		d.gate.down(fmt.Sprintf("test round %d", round))
		deadline := time.Now().Add(60 * time.Second)
		for d.gate.isQuiet() || d.currentServer() == before {
			if time.Now().After(deadline) {
				t.Fatalf("round %d: Tailscale was not started again", round)
			}
			time.Sleep(50 * time.Millisecond)
		}
		dialCtx, dialCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		_, err := d.dialTailnet(dialCtx, "tcp", "100.64.0.1:1")
		dialCancel()
		if err == errNetQuiet {
			t.Errorf("round %d: still quiet after the gate opened", round)
		}
	}
	if d.currentServer() == first {
		t.Error("the same tsnet.Server is still in use")
	}
	for _, want := range []string{"stopping Tailscale and going quiet", "rest: Tailscale is stopped", "rest: leaving quiet mode", "rest: Tailscale is running again"} {
		if !log.has(want) {
			t.Errorf("log lacks %q", want)
		}
	}
	cancel()
	d.currentServer().Close()
}
