package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// testCluster runs several Raft servers in one process. They call each
// other's handlers directly (arguments and replies are copied through gob,
// as a real network would), and each server can be cut off from the rest
// or killed and restarted on its saved state.
type testCluster struct {
	t *testing.T
	n int

	mu        sync.Mutex
	rafts     []*Raft // nil while a server is down
	storage   []*MemoryStorage
	connected []bool
	applied   []map[int]interface{} // per server: log index -> command applied there
	failure   string                // first inconsistency seen by an applier
}

func newTestCluster(t *testing.T, n int) *testCluster {
	c := &testCluster{t: t, n: n}
	c.rafts = make([]*Raft, n)
	c.storage = make([]*MemoryStorage, n)
	c.connected = make([]bool, n)
	c.applied = make([]map[int]interface{}, n)
	for i := 0; i < n; i++ {
		c.storage[i] = NewMemoryStorage()
		c.connected[i] = true
		c.start(i)
	}
	t.Cleanup(func() {
		for i := 0; i < n; i++ {
			c.kill(i)
		}
	})
	return c
}

func (c *testCluster) start(i int) {
	peers := make([]Peer, c.n)
	for j := range peers {
		peers[j] = &testPeer{c: c, from: i, to: j}
	}
	applyCh := make(chan ApplyMsg)
	rf, err := Make(peers, i, c.storage[i], applyCh)
	if err != nil {
		c.t.Fatalf("Make(%d): %v", i, err)
	}
	c.mu.Lock()
	c.rafts[i] = rf
	c.applied[i] = make(map[int]interface{}) // a restarted server applies its log again from the start
	c.mu.Unlock()
	go c.collect(i, rf, applyCh)
}

func (c *testCluster) kill(i int) {
	c.mu.Lock()
	rf := c.rafts[i]
	c.rafts[i] = nil
	c.mu.Unlock()
	if rf != nil {
		rf.Kill()
	}
}

func (c *testCluster) disconnect(i int) { c.setConnected(i, false) }
func (c *testCluster) connect(i int)    { c.setConnected(i, true) }

func (c *testCluster) setConnected(i int, connected bool) {
	c.mu.Lock()
	c.connected[i] = connected
	c.mu.Unlock()
}

// collect records what server i applies and checks it: entries must come
// in log order with no gaps, and no two servers may apply different
// commands at the same index.
func (c *testCluster) collect(i int, rf *Raft, applyCh chan ApplyMsg) {
	for {
		var msg ApplyMsg
		select {
		case msg = <-applyCh:
		case <-rf.done:
			return
		}
		c.mu.Lock()
		if c.rafts[i] == rf {
			if want := len(c.applied[i]) + 1; msg.Index != want {
				c.fail(fmt.Sprintf("server %d applied index %d, expected %d", i, msg.Index, want))
			}
			for j := range c.applied {
				if other, ok := c.applied[j][msg.Index]; ok && other != msg.Command {
					c.fail(fmt.Sprintf("index %d: server %d applied %v but server %d applied %v",
						msg.Index, i, msg.Command, j, other))
				}
			}
			c.applied[i][msg.Index] = msg.Command
		}
		c.mu.Unlock()
	}
}

// fail must be called with c.mu held.
func (c *testCluster) fail(what string) {
	if c.failure == "" {
		c.failure = what
	}
}

func (c *testCluster) check() {
	c.t.Helper()
	c.mu.Lock()
	failure := c.failure
	c.mu.Unlock()
	if failure != "" {
		c.t.Fatal(failure)
	}
}

// target returns the server a call from -> to would reach, or nil if the
// two cannot talk right now.
func (c *testCluster) target(from, to int) *Raft {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.connected[from] || !c.connected[to] {
		return nil
	}
	return c.rafts[to]
}

type testPeer struct {
	c        *testCluster
	from, to int
}

func viaGob(from interface{}, to interface{}) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(from); err != nil {
		panic(err)
	}
	if err := gob.NewDecoder(&buf).Decode(to); err != nil {
		panic(err)
	}
}

func (p *testPeer) Call(method string, args interface{}, reply interface{}) bool {
	rf := p.c.target(p.from, p.to)
	if rf == nil || rf.killed() {
		time.Sleep(5 * time.Millisecond)
		return false
	}
	switch method {
	case "Raft.RequestVote":
		var a RequestVoteArgs
		var r RequestVoteReply
		viaGob(args, &a)
		rf.RequestVote(a, &r)
		viaGob(r, reply)
	case "Raft.AppendEntries":
		var a AppendEntriesArgs
		var r AppendEntriesReply
		viaGob(args, &a)
		rf.AppendEntries(a, &r)
		viaGob(r, reply)
	default:
		panic("unknown method " + method)
	}
	// The reply is lost if the two were cut off, or the server died, meanwhile.
	return p.c.target(p.from, p.to) == rf && !rf.killed()
}

// leader waits for the connected servers to settle on a leader and returns
// it. No term may have two leaders.
func (c *testCluster) leader() int {
	c.t.Helper()
	for attempt := 0; attempt < 100; attempt++ {
		time.Sleep(50 * time.Millisecond)
		leaderOf := make(map[int]int) // term -> leader
		newest := -1
		c.mu.Lock()
		for i, rf := range c.rafts {
			if rf == nil || !c.connected[i] {
				continue
			}
			term, isLeader := rf.GetState()
			if !isLeader {
				continue
			}
			if other, ok := leaderOf[term]; ok {
				c.mu.Unlock()
				c.t.Fatalf("term %d has two leaders: %d and %d", term, other, i)
			}
			leaderOf[term] = i
			if term > newest {
				newest = term
			}
		}
		c.mu.Unlock()
		if newest >= 0 {
			return leaderOf[newest]
		}
	}
	c.t.Fatal("no leader was elected")
	return -1
}

// appliedCount returns how many servers have applied an entry at index,
// and the command (the same on all of them, or collect would have failed).
func (c *testCluster) appliedCount(index int) (int, interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	var command interface{}
	for i := range c.applied {
		if cmd, ok := c.applied[i][index]; ok {
			count++
			command = cmd
		}
	}
	return count, command
}

// commit submits command, retrying on whichever server is leader, until at
// least `servers` of them have applied it. Returns its log index.
func (c *testCluster) commit(command interface{}, servers int) int {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		index := -1
		for i := 0; i < c.n; i++ {
			c.mu.Lock()
			rf := c.rafts[i]
			connected := c.connected[i]
			c.mu.Unlock()
			if rf == nil || !connected {
				continue
			}
			if idx, _, isLeader := rf.Start(command); isLeader {
				index = idx
				break
			}
		}
		if index < 0 {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		// Give this attempt a while; a leader that has just been
		// replaced will never commit it.
		for waited := 0; waited < 100; waited++ {
			count, applied := c.appliedCount(index)
			if count > 0 && applied != command {
				break // another command took this index
			}
			if count >= servers {
				c.check()
				return index
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	c.check()
	c.t.Fatalf("command %v was not applied by %d servers", command, servers)
	return -1
}

func TestElection(t *testing.T) {
	c := newTestCluster(t, 3)
	leader := c.leader()

	// Every server should be in the leader's term.
	time.Sleep(100 * time.Millisecond)
	term, _ := c.rafts[leader].GetState()
	for i, rf := range c.rafts {
		if other, _ := rf.GetState(); other != term {
			t.Fatalf("server %d is in term %d, the leader in term %d", i, other, term)
		}
	}
}

func TestReElection(t *testing.T) {
	c := newTestCluster(t, 3)
	first := c.leader()

	// The leader drops off: the other two elect a new one.
	c.disconnect(first)
	second := c.leader()
	if second == first {
		t.Fatalf("disconnected server %d is still counted as leader", first)
	}

	// The old leader coming back must not disturb that.
	c.connect(first)
	second = c.leader()

	// With two of three gone, the one that is left cannot win an election.
	other := (second + 1) % 3
	last := 3 - second - other
	c.disconnect(second)
	c.disconnect(other)
	time.Sleep(time.Second)
	if _, isLeader := c.rafts[last].GetState(); isLeader {
		t.Fatalf("server %d became leader without a majority", last)
	}

	// A majority again: a leader again.
	c.connect(other)
	c.leader()
}

func TestAgreement(t *testing.T) {
	c := newTestCluster(t, 5)
	for i := 1; i <= 3; i++ {
		if count, _ := c.appliedCount(i); count > 0 {
			t.Fatalf("index %d was applied before anything was submitted", i)
		}
		if index := c.commit(i*100, 5); index != i {
			t.Fatalf("command %d got index %d, expected %d", i*100, index, i)
		}
	}
}

func TestFollowerFailure(t *testing.T) {
	c := newTestCluster(t, 3)
	c.commit(101, 3)

	// One follower down: the other two still agree.
	leader := c.leader()
	c.disconnect((leader + 1) % 3)
	c.commit(102, 2)
	c.commit(103, 2)

	// Both followers down: nothing can be committed.
	leader = c.leader()
	c.disconnect((leader + 1) % 3)
	c.disconnect((leader + 2) % 3)
	index, _, isLeader := c.rafts[leader].Start(104)
	if !isLeader {
		t.Fatalf("server %d should still think it is leader", leader)
	}
	time.Sleep(time.Second)
	if count, _ := c.appliedCount(index); count != 0 {
		t.Fatalf("index %d was applied by %d servers without a majority", index, count)
	}

	// Everyone back: the cluster agrees again.
	c.connect((leader + 1) % 3)
	c.connect((leader + 2) % 3)
	c.commit(105, 3)
}

// A leader that was cut off with entries nobody else has must drop them
// when it rejoins and take the new leader's log.
func TestRejoin(t *testing.T) {
	c := newTestCluster(t, 3)
	c.commit(101, 3)

	// Cut the leader off and give it entries it cannot commit.
	first := c.leader()
	c.disconnect(first)
	c.rafts[first].Start(102)
	c.rafts[first].Start(103)
	c.rafts[first].Start(104)

	// The other two move on.
	c.commit(105, 2)

	// Swap: the new leader goes, the old one comes back.
	second := c.leader()
	c.disconnect(second)
	c.connect(first)
	c.commit(106, 2)

	// All three end up with the same log.
	c.connect(second)
	index := c.commit(107, 3)
	for _, want := range []interface{}{102, 103, 104} {
		for i := 1; i <= index; i++ {
			if _, got := c.appliedCount(i); got == want {
				t.Fatalf("uncommitted command %v was applied at index %d", want, i)
			}
		}
	}
}

func TestPersistence(t *testing.T) {
	c := newTestCluster(t, 3)
	c.commit(11, 3)
	c.commit(12, 3)

	// Restart everything. The log must come back from storage.
	for i := 0; i < 3; i++ {
		c.kill(i)
	}
	for i := 0; i < 3; i++ {
		c.start(i)
	}
	index := c.commit(13, 3)
	if index != 3 {
		t.Fatalf("after a restart the next command got index %d, expected 3", index)
	}
	for i, want := range []interface{}{11, 12, 13} {
		if count, got := c.appliedCount(i + 1); count != 3 || got != want {
			t.Fatalf("index %d: %d servers applied %v, expected 3 to apply %v", i+1, count, got, want)
		}
	}

	// Restart just the leader; it must catch up on what it missed.
	leader := c.leader()
	c.kill(leader)
	c.commit(14, 2)
	c.start(leader)
	c.commit(15, 3)
}

type brokenStorage struct{ state []byte }

func (s brokenStorage) Save([]byte) error     { return nil }
func (s brokenStorage) Load() ([]byte, error) { return s.state, nil }

func TestCorruptStateIsRejected(t *testing.T) {
	if _, err := Make(nil, 0, brokenStorage{[]byte("not a raft state")}, make(chan ApplyMsg)); err == nil {
		t.Fatal("Make accepted corrupt saved state")
	}
}

func TestFileStorage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	storage := NewFileStorage(path)

	state, err := storage.Load()
	if err != nil || len(state) != 0 {
		t.Fatalf("Load before any Save = %q, %v; expected nothing", state, err)
	}
	for _, want := range []string{"first", "second, longer", "3"} {
		if err := storage.Save([]byte(want)); err != nil {
			t.Fatal(err)
		}
		// A new FileStorage, as after a restart.
		got, err := NewFileStorage(path).Load()
		if err != nil || string(got) != want {
			t.Fatalf("Load = %q, %v; expected %q", got, err, want)
		}
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("temporary file left behind (%v)", err)
	}
}
