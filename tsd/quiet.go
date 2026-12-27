package main

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"sync"
	"syscall"
	"time"

	"tailscale.com/net/netmon"
	"tailscale.com/tsnet"
)

// Rest mode.
//
// When the console goes to rest, its network is taken down a couple of
// seconds before the processes are frozen: every socket fails with errno 163.
// The daemon used to react at once (reopen the listeners, have Tailscale
// rebind and re-STUN, probe DNS servers), and when the console woke up
// Tailscale reconnected many times a second while the network had an address
// but no route yet. A console with the daemon running often did not come back
// from rest; with the process stopped (SIGSTOP) over the same period it always
// did.
//
// So the daemon now behaves as if it were stopped. When the network goes down
// it shuts Tailscale down, opens no sockets and sends nothing ("quiet"). It
// then only looks at the routing table, slowly, and starts Tailscale and its
// listeners again once the console has had the same address and default route
// for a while. A jump in the clock means the console slept; after one it does
// nothing at all for a moment and then starts counting from zero.

// errnoNetDown is what the PS5 returns on a socket whose network went away.
const errnoNetDown = syscall.Errno(163)

// isNetDown reports whether err is the PS5's "the network went away".
func isNetDown(err error) bool {
	var errno syscall.Errno
	return errors.As(err, &errno) && errno == errnoNetDown
}

var errNetQuiet = errors.New("the console's network is down; waiting for it to come back")

// How the quiet period is timed. Variables so that tests can shorten them.
var (
	// quietPoll is how often the network is looked at while quiet.
	quietPoll = 5 * time.Second
	// quietMin is the shortest quiet period: going to rest takes a few
	// seconds, and the network may still look fine during them.
	quietMin = 20 * time.Second
	// quietAfterWake is how long nothing at all is done after the clock
	// jumped, that is, after the console woke up.
	quietAfterWake = 15 * time.Second
	// quietStable is how many looks in a row must show the same address and
	// route before Tailscale is started again.
	quietStable = 3
	// quietJump is how much longer than quietPoll a pause must have taken to
	// count as the console having slept.
	quietJump = 3 * time.Second
	// quietNoRoute is how long to wait for a default route when the console
	// has an address but none shows up (and the clock did not jump).
	quietNoRoute = 3 * time.Minute
	// restartRetry is the pause between attempts to start Tailscale again,
	// should that fail.
	restartRetry = 30 * time.Second
)

// netGate says whether the console's network is down. Everything that would
// open a socket waits at the gate.
type netGate struct {
	mu      sync.Mutex
	quiet   bool
	reason  string
	opened  chan struct{} // closed while the gate is open
	tripped chan struct{} // tells the supervisor that the gate closed
}

func newNetGate() *netGate {
	g := &netGate{opened: make(chan struct{}), tripped: make(chan struct{}, 1)}
	close(g.opened)
	return g
}

// down closes the gate. It is safe to call from anywhere, any number of times.
func (g *netGate) down(reason string) {
	if g == nil {
		return
	}
	g.mu.Lock()
	if !g.quiet {
		g.quiet = true
		g.reason = reason
		g.opened = make(chan struct{})
		select {
		case g.tripped <- struct{}{}:
		default:
		}
	}
	g.mu.Unlock()
}

// up opens the gate again.
func (g *netGate) up() {
	g.mu.Lock()
	if g.quiet {
		g.quiet = false
		close(g.opened)
	}
	g.mu.Unlock()
}

func (g *netGate) isQuiet() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.quiet
}

func (g *netGate) why() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.reason
}

// wait blocks while the gate is closed. It reports false if stop was closed
// first.
func (g *netGate) wait(stop <-chan struct{}) bool {
	if g == nil {
		return true
	}
	for {
		g.mu.Lock()
		quiet, opened := g.quiet, g.opened
		g.mu.Unlock()
		if !quiet {
			return true
		}
		select {
		case <-opened:
		case <-stop:
			return false
		}
	}
}

// netSample describes the console's connection to the local network: its
// address and default gateway. ok is false while either is missing. hasAddr
// reports whether any interface has a usable address at all.
type netSample struct {
	desc    string
	ok      bool
	hasAddr bool
}

// sampleNetwork reads the routing table and the interface list. It opens no
// socket and sends nothing. A variable so that tests can replace it.
var sampleNetwork = func() netSample {
	var s netSample
	netmon.ForeachInterfaceAddress(func(i netmon.Interface, pfx netip.Prefix) {
		a := pfx.Addr()
		if i.IsUp() && !i.IsLoopback() && a.IsGlobalUnicast() {
			if !s.hasAddr {
				s.desc = a.String() + ", no default route"
			}
			s.hasAddr = true
		}
	})
	if !s.hasAddr {
		s.desc = "no address"
		return s
	}
	gw, self, ok := netmon.LikelyHomeRouterIP()
	if ok && gw.IsValid() && self.IsValid() {
		s.ok = true
		s.desc = fmt.Sprintf("%v via %v", self, gw)
	}
	return s
}

// waitForNetwork returns once the network has been up and unchanged for long
// enough, or false when ctx ends first. It only sleeps and reads the routing
// table.
func waitForNetwork(ctx context.Context, logf func(string, ...any)) bool {
	start := time.Now()
	last := start
	notBefore := start.Add(quietMin)
	sinceJump := start
	var prev netSample
	same := 0
	said := ""
	say := func(format string, args ...any) {
		// The same line again and again would fill the log.
		if msg := fmt.Sprintf(format, args...); msg != said {
			said = msg
			logf("%s", msg)
		}
	}
	timer := time.NewTimer(quietPoll)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
		}
		timer.Reset(quietPoll)

		// The console's clock keeps going while it sleeps and this process
		// does not, so a pause that took much longer than asked for is a
		// rest. Both clocks are looked at; which of them counts the sleep is
		// the kernel's business.
		now := time.Now()
		mono := now.Sub(last)
		wall := now.Round(0).Sub(last.Round(0))
		last = now
		if jump := max(mono, wall); jump > quietPoll+quietJump || wall < -quietJump {
			logf("rest: the clock jumped by %v, so the console slept; staying quiet for %v more", jump.Round(time.Second), quietAfterWake)
			notBefore = now.Add(quietAfterWake)
			sinceJump = now
			prev, same, said = netSample{}, 0, ""
			continue
		}
		if now.Before(notBefore) {
			continue
		}

		s := sampleNetwork()
		switch {
		case s.ok && s == prev:
			same++
		case s.ok:
			same = 1
			say("rest: the network is up (%s); checking that it stays that way", s.desc)
		default:
			same = 0
			say("rest: the network is not ready (%s); still quiet", s.desc)
		}
		prev = s
		if same >= quietStable {
			logf("rest: the network has been stable for %v (%s)", time.Duration(quietStable-1)*quietPoll, s.desc)
			return true
		}
		// A network without a default gateway that this code recognises must
		// not keep the daemon quiet for ever.
		if !s.ok && s.hasAddr && now.Sub(sinceJump) > quietNoRoute {
			logf("rest: still no default route after %v (%s); carrying on without one", quietNoRoute, s.desc)
			return true
		}
	}
}

// tsSession is what runs alongside one tsnet.Server.
type tsSession struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
	udp    *udpExposer
}

// currentServer returns the tsnet.Server in use. While quiet that is the one
// that was shut down, whose calls fail.
func (d *daemon) currentServer() *tsnet.Server {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.srv
}

// startSession starts what depends on the running tsnet.Server (d.srv, d.lc).
func (d *daemon) startSession(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	srv := d.currentServer()
	srv.RegisterFallbackTCPHandler(d.forwardToLocalhost)
	se := &tsSession{cancel: cancel}
	se.udp = &udpExposer{listen: srv.ListenPacket, logf: d.logf, targetHost: "127.0.0.1", allow: d.allowedFromAddr}
	d.mu.Lock()
	d.session = se
	d.udp = se.udp
	d.mu.Unlock()
	for _, f := range []func(){
		func() { d.watch(ctx) },
		func() { d.recoverLogin(ctx) },
		func() { d.exposeUDP(ctx, srv, se.udp) },
		func() { d.collectFiles(ctx) },
	} {
		se.wg.Add(1)
		go func() {
			defer se.wg.Done()
			f()
		}()
	}
}

// stopTailscale shuts Tailscale down: its sockets are closed and nothing of
// it is left running. It returns a channel that is closed when that is done.
func (d *daemon) stopTailscale() <-chan struct{} {
	d.mu.Lock()
	se, srv := d.session, d.srv
	d.session = nil
	prev := d.state
	d.state, d.notified = "", ""
	d.mu.Unlock()
	if prev != "" {
		d.logf("state: %s -> (stopped)", prev)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if se != nil {
			se.cancel()
			se.udp.stop()
		}
		srv.Close()
		if se != nil {
			se.wg.Wait()
		}
	}()
	return done
}

// startTailscale starts Tailscale again after stopTailscale.
func (d *daemon) startTailscale(ctx context.Context) error {
	srv := d.newServer()
	if err := srv.Start(); err != nil {
		srv.Close()
		return fmt.Errorf("starting tailscale: %w", err)
	}
	lc, err := srv.LocalClient()
	if err != nil {
		srv.Close()
		return fmt.Errorf("local client: %w", err)
	}
	d.mu.Lock()
	d.srv, d.lc = srv, lc
	d.lastTsnetMsg = ""
	d.mu.Unlock()
	routesCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = d.applyAcceptRoutes(routesCtx)
	cancel()
	if err != nil {
		d.logf("accept routes: %v", err)
	}
	d.startSession(ctx)
	return nil
}

// superviseNetwork keeps the daemon quiet while the console's network is
// down, which above all means while it goes to rest and wakes up again.
func (d *daemon) superviseNetwork(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-d.gate.tripped:
		}
		began := time.Now()
		d.logf("rest: the network went down (%s); stopping Tailscale and going quiet", d.gate.why())
		stopped := d.stopTailscale()
		select {
		case <-stopped:
			d.logf("rest: Tailscale is stopped; nothing is sent until the network is back and stable")
		case <-time.After(15 * time.Second):
			d.logf("rest: Tailscale is taking long to stop; staying quiet anyway")
		case <-ctx.Done():
			return
		}

		for {
			if !waitForNetwork(ctx, d.logf) {
				return
			}
			// A new Tailscale must not start next to one that is still
			// shutting down: they would share the state directory.
			select {
			case <-stopped:
			case <-time.After(30 * time.Second):
				d.logf("rest: the old Tailscale has still not stopped; waiting")
				continue
			case <-ctx.Done():
				return
			}
			break
		}
		if d.dns != nil {
			d.dns.reset()
		}
		d.logf("rest: leaving quiet mode after %v; starting Tailscale again", time.Since(began).Round(time.Second))
		// From here on the listeners may open their sockets again, and
		// names are looked up again.
		d.gate.up()
		for {
			err := d.startTailscale(ctx)
			if err == nil {
				d.logf("rest: Tailscale is running again")
				break
			}
			d.logf("rest: %v; trying again in %v", err, restartRetry)
			select {
			case <-ctx.Done():
				return
			case <-time.After(restartRetry):
			}
			if d.gate.isQuiet() {
				break // the network went down again; start over
			}
		}
	}
}
