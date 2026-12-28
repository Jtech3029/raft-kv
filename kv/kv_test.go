package kv

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jtech3029/raft-kv/raft"
)

// faults decides what the test network does to a call. Servers in
// different groups cannot reach each other; when lossy, calls are delayed
// and some requests and replies are dropped.
type faults struct {
	mu    sync.Mutex
	group []int
	lossy bool
}

func (f *faults) partition(groups ...[]int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for g, members := range groups {
		for _, server := range members {
			f.group[server] = g
		}
	}
}

func (f *faults) heal() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.group {
		f.group[i] = 0
	}
}

func (f *faults) setLossy(lossy bool) {
	f.mu.Lock()
	f.lossy = lossy
	f.mu.Unlock()
}

// state returns whether from can reach to, and whether the network is lossy.
// A client (from < 0) can reach every server.
func (f *faults) state(from, to int) (connected bool, lossy bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return from < 0 || f.group[from] == f.group[to], f.lossy
}

// faultyPeer sits in front of a real connection and applies the faults.
type faultyPeer struct {
	f        *faults
	from, to int
	real     caller
}

func (p *faultyPeer) Call(method string, args interface{}, reply interface{}) bool {
	connected, lossy := p.f.state(p.from, p.to)
	if !connected {
		time.Sleep(20 * time.Millisecond)
		return false
	}
	if !lossy {
		return p.real.Call(method, args, reply)
	}
	time.Sleep(time.Duration(rand.Intn(20)) * time.Millisecond)
	if rand.Intn(10) == 0 {
		return false // request lost
	}
	ok := p.real.Call(method, args, reply)
	if rand.Intn(10) == 0 {
		return false // reply lost: the request ran, but the caller cannot know
	}
	return ok
}

// cluster is a set of real nodes on localhost TCP ports, each with its own
// data directory.
type cluster struct {
	t     *testing.T
	f     *faults
	addrs []string
	dirs  []string
	nodes []*Node // nil while a node is down
}

func newCluster(t *testing.T, n int) *cluster {
	c := &cluster{t: t, f: &faults{group: make([]int, n)}}
	c.addrs = make([]string, n)
	c.dirs = make([]string, n)
	c.nodes = make([]*Node, n)

	// Every node needs every address before it starts, so open all the
	// listeners first.
	listeners := make([]net.Listener, n)
	for i := range listeners {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = ln
		c.addrs[i] = ln.Addr().String()
		c.dirs[i] = t.TempDir()
	}
	t.Cleanup(func() {
		for i := range c.nodes {
			c.stop(i)
		}
	})
	for i := range listeners {
		c.startOn(i, listeners[i])
	}
	return c
}

func (c *cluster) startOn(i int, ln net.Listener) {
	c.t.Helper()
	node, err := Start(Config{
		Cluster:  c.addrs,
		ID:       i,
		DataDir:  c.dirs[i],
		listener: ln,
		wrapPeer: func(to int, peer raft.Peer) raft.Peer {
			return &faultyPeer{f: c.f, from: i, to: to, real: peer}
		},
	})
	if err != nil {
		c.t.Fatalf("starting node %d: %v", i, err)
	}
	c.nodes[i] = node
}

// start brings node i back up on its old address and data directory.
func (c *cluster) start(i int) {
	c.t.Helper()
	var ln net.Listener
	var err error
	for attempt := 0; attempt < 50; attempt++ {
		if ln, err = net.Listen("tcp", c.addrs[i]); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		c.t.Fatalf("restarting node %d: %v", i, err)
	}
	c.startOn(i, ln)
}

func (c *cluster) stop(i int) {
	if c.nodes[i] != nil {
		c.nodes[i].Close()
		c.nodes[i] = nil
	}
}

// clerk returns a client that knows the given servers (all of them if none
// are given) and is subject to the network's lossiness.
func (c *cluster) clerk(servers ...int) *Clerk {
	if len(servers) == 0 {
		for i := range c.addrs {
			servers = append(servers, i)
		}
	}
	var addrs []string
	for _, i := range servers {
		addrs = append(addrs, c.addrs[i])
	}
	ck := NewClerk(addrs)
	for j, i := range servers {
		ck.servers[j] = &faultyPeer{f: c.f, from: -1, to: i, real: ck.conns[j]}
	}
	c.t.Cleanup(ck.Close)
	return ck
}

// leader waits for a leader and returns its id.
func (c *cluster) leader() int {
	c.t.Helper()
	for attempt := 0; attempt < 100; attempt++ {
		time.Sleep(50 * time.Millisecond)
		leader, newest := -1, -1
		for i, node := range c.nodes {
			if node == nil {
				continue
			}
			if term, isLeader := node.server.Raft().GetState(); isLeader && term > newest {
				leader, newest = i, term
			}
		}
		if leader >= 0 {
			return leader
		}
	}
	c.t.Fatal("no leader was elected")
	return -1
}

func within(d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	_ = cancel // tests are short-lived; the timeout cleans up
	return ctx
}

func put(t *testing.T, ck *Clerk, key, value string) {
	t.Helper()
	if err := ck.Put(within(15*time.Second), key, value); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
}

func appendTo(t *testing.T, ck *Clerk, key, value string) {
	t.Helper()
	if err := ck.Append(within(15*time.Second), key, value); err != nil {
		t.Fatalf("Append(%q): %v", key, err)
	}
}

func get(t *testing.T, ck *Clerk, key string) string {
	t.Helper()
	value, _, err := ck.Get(within(15*time.Second), key)
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	return value
}

func expect(t *testing.T, ck *Clerk, key, want string) {
	t.Helper()
	if got := get(t, ck, key); got != want {
		t.Fatalf("Get(%q) = %q, expected %q", key, got, want)
	}
}

func marker(client, j int) string { return fmt.Sprintf("x %d %d y", client, j) }

// checkAppends checks that value holds each of the client's first count
// markers exactly once and in order: none lost, none applied twice.
func checkAppends(t *testing.T, value string, client, count int) {
	t.Helper()
	last := -1
	for j := 0; j < count; j++ {
		want := marker(client, j)
		at := strings.Index(value, want)
		if at < 0 {
			t.Fatalf("client %d: append %d is missing", client, j)
		}
		if strings.LastIndex(value, want) != at {
			t.Fatalf("client %d: append %d was applied more than once", client, j)
		}
		if at <= last {
			t.Fatalf("client %d: append %d is out of order", client, j)
		}
		last = at
	}
	// A request the client gave up on may still have been applied, but
	// never twice.
	if extra := marker(client, count); strings.Count(value, extra) > 1 {
		t.Fatalf("client %d: unacknowledged append %d was applied more than once", client, count)
	}
}

// appendConcurrently runs `clients` clerks that each append `count` markers
// to key at the same time.
func appendConcurrently(t *testing.T, c *cluster, key string, clients, count int) {
	t.Helper()
	errs := make(chan error, clients)
	for client := 0; client < clients; client++ {
		ck := c.clerk()
		go func(client int) {
			for j := 0; j < count; j++ {
				if err := ck.Append(within(30*time.Second), key, marker(client, j)); err != nil {
					errs <- fmt.Errorf("client %d append %d: %v", client, j, err)
					return
				}
			}
			errs <- nil
		}(client)
	}
	for client := 0; client < clients; client++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

func TestBasic(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()

	if value, found, err := ck.Get(within(15*time.Second), "missing"); err != nil || found || value != "" {
		t.Fatalf("Get of a missing key = %q, %v, %v", value, found, err)
	}
	put(t, ck, "a", "1")
	expect(t, ck, "a", "1")
	put(t, ck, "a", "2")
	appendTo(t, ck, "a", "3")
	appendTo(t, ck, "b", "new")
	expect(t, ck, "a", "23")
	expect(t, ck, "b", "new")

	if value, found, _ := ck.Get(within(15*time.Second), "a"); !found || value != "23" {
		t.Fatalf("Get(a) = %q, found=%v", value, found)
	}

	// A second client sees the same data.
	expect(t, c.clerk(), "a", "23")
}

func TestConcurrentClients(t *testing.T) {
	c := newCluster(t, 5)
	const clients, count = 5, 20
	appendConcurrently(t, c, "k", clients, count)

	value := get(t, c.clerk(), "k")
	for client := 0; client < clients; client++ {
		checkAppends(t, value, client, count)
	}
}

// Dropped requests and replies make clients and servers retry; every
// write must still be applied exactly once.
func TestUnreliableNetwork(t *testing.T) {
	c := newCluster(t, 5)
	c.f.setLossy(true)
	const clients, count = 5, 10
	appendConcurrently(t, c, "k", clients, count)

	c.f.setLossy(false)
	value := get(t, c.clerk(), "k")
	for client := 0; client < clients; client++ {
		checkAppends(t, value, client, count)
	}
}

func TestLeaderCrash(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	put(t, ck, "a", "before")

	// Lose the leader: the other two carry on.
	first := c.leader()
	c.stop(first)
	expect(t, ck, "a", "before")
	appendTo(t, ck, "a", "+during")

	// It comes back and another one goes: the returning server must have
	// caught up for the cluster to still have the data.
	c.start(first)
	time.Sleep(500 * time.Millisecond)
	second := c.leader()
	if second == first {
		second = (first + 1) % 3
	}
	c.stop(second)
	expect(t, ck, "a", "before+during")
	appendTo(t, ck, "a", "+after")
	expect(t, ck, "a", "before+during+after")
}

// Everything goes down at once; the data must come back from disk.
func TestRestartWholeCluster(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	put(t, ck, "a", "1")
	appendTo(t, ck, "a", "2")
	put(t, ck, "b", "kept")

	for i := range c.nodes {
		c.stop(i)
	}
	for i := range c.nodes {
		c.start(i)
	}

	expect(t, ck, "a", "12")
	expect(t, ck, "b", "kept")
	appendTo(t, ck, "a", "3")
	expect(t, c.clerk(), "a", "123")
}

// Servers cut off from the majority must not answer, not even reads, and
// must come back in line once the partition heals.
func TestMinorityCannotServe(t *testing.T) {
	c := newCluster(t, 5)
	put(t, c.clerk(), "a", "old")

	// Put the leader on the small side, where it will go on believing it
	// is leader.
	leader := c.leader()
	var minority, majority []int
	for i := 0; i < 5; i++ {
		if i == leader || i == (leader+1)%5 {
			minority = append(minority, i)
		} else {
			majority = append(majority, i)
		}
	}
	c.f.partition(majority, minority)

	// The majority side works and moves on.
	put(t, c.clerk(majority...), "a", "new")

	// The minority side must answer neither a write nor a (stale) read.
	small := c.clerk(minority...)
	if value, _, err := small.Get(within(2*time.Second), "a"); err == nil {
		t.Fatalf("the minority answered a read with %q", value)
	}
	if err := small.Put(within(2*time.Second), "b", "lost?"); err == nil {
		t.Fatal("the minority accepted a write")
	}

	// Healed: the old leader finds out it was replaced and steps down.
	c.f.heal()
	steppedDown := false
	for attempt := 0; attempt < 100 && !steppedDown; attempt++ {
		time.Sleep(50 * time.Millisecond)
		_, isLeader := c.nodes[leader].server.Raft().GetState()
		steppedDown = !isLeader || c.leader() == leader // unless it won a new election
	}
	if !steppedDown {
		t.Fatalf("server %d still thinks it leads the old term", leader)
	}

	// The write the minority could not commit may have been applied after
	// the heal or not at all, but nothing the majority did is lost and a
	// new write wins either way.
	ck := c.clerk()
	expect(t, ck, "a", "new")
	put(t, ck, "b", "final")
	expect(t, ck, "b", "final")
}

// Clients keep appending while the network is lossy and servers are
// repeatedly partitioned, crashed and restarted.
func TestPartitionsAndCrashes(t *testing.T) {
	const servers, clients = 5, 3
	c := newCluster(t, servers)
	c.f.setLossy(true)

	stop := make(chan struct{})
	counts := make([]int, clients) // appends each client had acknowledged
	errs := make(chan error, clients)
	for client := 0; client < clients; client++ {
		ck := c.clerk()
		go func(client int) {
			for j := 0; ; j++ {
				select {
				case <-stop:
					errs <- nil
					return
				default:
				}
				if err := ck.Append(within(30*time.Second), "k", marker(client, j)); err != nil {
					errs <- fmt.Errorf("client %d append %d: %v", client, j, err)
					return
				}
				counts[client] = j + 1
			}
		}(client)
	}

	pause := func(min, spread int) {
		time.Sleep(time.Duration(min+rand.Intn(spread)) * time.Millisecond)
	}
	for end := time.Now().Add(8 * time.Second); time.Now().Before(end); {
		if rand.Intn(2) == 0 {
			// Split the servers into two random groups.
			order := rand.Perm(servers)
			cut := 1 + rand.Intn(servers-1)
			c.f.partition(order[:cut], order[cut:])
			pause(300, 400)
			c.f.heal()
		} else {
			victim := rand.Intn(servers)
			c.stop(victim)
			pause(300, 400)
			c.start(victim)
		}
		pause(200, 300) // a stretch where progress is possible
	}
	c.f.heal()
	c.f.setLossy(false)

	close(stop)
	for client := 0; client < clients; client++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}

	value := get(t, c.clerk(), "k")
	total := 0
	for client := 0; client < clients; client++ {
		checkAppends(t, value, client, counts[client])
		total += counts[client]
	}
	if total == 0 {
		t.Fatal("no append got through at all")
	}
	t.Logf("%d appends acknowledged", total)
}
