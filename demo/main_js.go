// The browser demo: five real servers (the same raft and kv packages the
// kvserver binary uses) running in one WebAssembly module. The only thing
// replaced is the network, which here is slow enough to watch and tells the
// page about every message.
//
//	GOOS=js GOARCH=wasm go build -o docs/raftkv.wasm ./demo
package main

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"syscall/js"
	"time"

	"github.com/Jtech3029/raft-kv/kv"
	"github.com/Jtech3029/raft-kv/raft"
)

const servers = 5

// How long a message takes to cross the network, one way.
const flight = 400 * time.Millisecond

var (
	mu      sync.Mutex
	nodes   [servers]*kv.Server // nil while a server is crashed
	storage [servers]*raft.MemoryStorage
	cutOff  [servers]bool // true while a server is unplugged from the network

	clientID   = rand.Int63()
	requestID  int64
	lastLeader int
)

func main() {
	// Slow everything down about 20x so it can be followed by eye.
	raft.HeartbeatInterval = 1200 * time.Millisecond
	raft.ElectionTimeout = 3 * time.Second
	raft.ApplyInterval = 100 * time.Millisecond
	kv.ApplyTimeout = 4 * time.Second

	for i := 0; i < servers; i++ {
		storage[i] = raft.NewMemoryStorage()
		start(i)
	}

	js.Global().Set("raftkvState", js.FuncOf(func(js.Value, []js.Value) interface{} { return state() }))
	js.Global().Set("raftkvCrash", js.FuncOf(func(_ js.Value, args []js.Value) interface{} {
		toggleCrash(args[0].Int())
		return nil
	}))
	js.Global().Set("raftkvCut", js.FuncOf(func(_ js.Value, args []js.Value) interface{} {
		mu.Lock()
		cutOff[args[0].Int()] = !cutOff[args[0].Int()]
		mu.Unlock()
		return nil
	}))
	js.Global().Set("raftkvWrite", js.FuncOf(func(_ js.Value, args []js.Value) interface{} {
		go write(args[0].String(), args[1].String(), args[2].String(), args[3])
		return nil
	}))
	js.Global().Call("raftkvReady")

	select {} // keep the module alive
}

// start boots server i on whatever it last saved.
func start(i int) {
	peers := make([]raft.Peer, servers)
	for j := range peers {
		peers[j] = &link{from: i, to: j}
	}
	server, err := kv.NewServer(peers, i, storage[i])
	if err != nil {
		panic(err)
	}
	mu.Lock()
	nodes[i] = server
	mu.Unlock()
}

func toggleCrash(i int) {
	mu.Lock()
	server := nodes[i]
	nodes[i] = nil
	mu.Unlock()
	if server != nil {
		server.Close() // everything in memory is gone; storage[i] survives
	} else {
		start(i)
	}
}

// target returns the server a message from -> to would reach right now, or
// nil if it would be lost.
func target(from, to int) *kv.Server {
	mu.Lock()
	defer mu.Unlock()
	if cutOff[from] || cutOff[to] || nodes[from] == nil {
		return nil
	}
	return nodes[to]
}

// link is the simulated network connection from one server to another.
type link struct {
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

func show(from, to int, kind string, delivered bool) {
	js.Global().Call("raftkvMessage", from, to, kind, int(flight/time.Millisecond), delivered)
}

func (l *link) Call(method string, args interface{}, reply interface{}) bool {
	server := target(l.from, l.to)

	kind := "vote"
	if method == "Raft.AppendEntries" {
		kind = "heartbeat"
		if server != nil {
			// The leader always sends its whole log; what matters is
			// whether any of it is news to this follower.
			a := args.(raft.AppendEntriesArgs)
			status := server.Raft().Status()
			if len(a.Entries)-1 > len(status.Log) || a.LeaderCommit > status.CommitIndex {
				kind = "append"
			}
		}
	}

	// The request travels...
	show(l.from, l.to, kind, server != nil)
	time.Sleep(flight)
	if server == nil || target(l.from, l.to) != server {
		return false
	}

	// ...the real handler runs on the other server...
	ok := false
	switch method {
	case "Raft.RequestVote":
		var a raft.RequestVoteArgs
		var r raft.RequestVoteReply
		viaGob(args, &a)
		server.Raft().RequestVote(a, &r)
		viaGob(r, reply)
		ok = r.VoteGranted
	case "Raft.AppendEntries":
		var a raft.AppendEntriesArgs
		var r raft.AppendEntriesReply
		viaGob(args, &a)
		server.Raft().AppendEntries(a, &r)
		viaGob(r, reply)
		ok = r.Success || kind == "heartbeat"
	}

	// ...and the reply travels back.
	delivered := target(l.to, l.from) != nil
	replyKind := kind + "-yes"
	if !ok {
		replyKind = kind + "-no"
	}
	show(l.to, l.from, replyKind, delivered)
	time.Sleep(flight)
	return delivered && target(l.to, l.from) != nil
}

// write plays the part of a client: it sends the request to one server
// after another, starting with the last known leader, until one commits it.
// Retries reuse the same request id, so the write is applied once.
func write(op, key, value string, done js.Value) {
	mu.Lock()
	requestID++
	args := kv.PutAppendArgs{Key: key, Value: value, Op: op, ClientId: clientID, RequestId: requestID}
	first := lastLeader
	mu.Unlock()

	began := time.Now()
	for attempt := 0; attempt < 2*servers; attempt++ {
		i := (first + attempt) % servers
		mu.Lock()
		server := nodes[i]
		mu.Unlock()
		if server == nil {
			continue
		}
		js.Global().Call("raftkvClient", i)
		var reply kv.PutAppendReply
		server.PutAppend(&args, &reply)
		if reply.Err == kv.OK {
			mu.Lock()
			lastLeader = i
			mu.Unlock()
			done.Invoke(true, i, int(time.Since(began)/time.Millisecond))
			return
		}
		time.Sleep(150 * time.Millisecond)
	}
	done.Invoke(false, -1, int(time.Since(began)/time.Millisecond))
}

type entryView struct {
	Term int    `json:"term"`
	Text string `json:"text"`
}

type nodeView struct {
	Up     bool        `json:"up"`
	Cut    bool        `json:"cut"`
	Leader bool        `json:"leader"`
	Term   int         `json:"term"`
	Commit int         `json:"commit"`
	Log    []entryView `json:"log"`
	Data   []string    `json:"data"`
}

// state describes every server, as JSON, for the page to draw.
func state() string {
	mu.Lock()
	current := nodes
	cut := cutOff
	mu.Unlock()

	views := make([]nodeView, servers)
	for i, server := range current {
		views[i].Cut = cut[i]
		if server == nil {
			continue
		}
		status := server.Raft().Status()
		views[i].Up = true
		views[i].Leader = status.IsLeader
		views[i].Term = status.Term
		views[i].Commit = status.CommitIndex
		for _, entry := range status.Log {
			text := "?"
			if op, ok := entry.Command.(kv.Op); ok {
				switch op.Op {
				case "Put":
					text = fmt.Sprintf("%s=%s", op.Key, op.Value)
				case "Append":
					text = fmt.Sprintf("%s+=%s", op.Key, op.Value)
				default:
					text = "get " + op.Key
				}
			}
			views[i].Log = append(views[i].Log, entryView{Term: entry.Term, Text: text})
		}
		for key, value := range server.Snapshot() {
			views[i].Data = append(views[i].Data, key+"="+value)
		}
		sort.Strings(views[i].Data)
	}
	out, _ := json.Marshal(views)
	return string(out)
}
