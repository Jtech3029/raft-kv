package kv

import (
	"context"
	"crypto/rand"
	"math/big"
	"sync"
	"time"

	"github.com/Jtech3029/raft-kv/transport"
)

const (
	// Longer than the server's applyTimeout, so a slow commit is
	// reported by the server rather than cut off by the client.
	clerkCallTimeout = time.Second

	// Pause after every server has turned a request down, e.g. during
	// an election.
	clerkRetryPause = 50 * time.Millisecond
)

// caller is one server as the clerk sees it.
type caller interface {
	Call(method string, args interface{}, reply interface{}) bool
}

// Clerk is the client side of the key-value service. Safe for concurrent
// use; requests are sent one at a time.
type Clerk struct {
	mu        sync.Mutex
	servers   []caller
	conns     []*transport.Client
	clientId  int64 // random, identifies this clerk to the servers
	requestId int64 // sequence number of the next request
	leader    int   // server that answered last; try it first
}

func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	x := bigx.Int64()
	return x
}

// NewClerk returns a clerk for the cluster whose servers listen on addrs.
// It connects lazily, so this never fails.
func NewClerk(addrs []string) *Clerk {
	servers := make([]caller, len(addrs))
	conns := make([]*transport.Client, len(addrs))
	for i, addr := range addrs {
		conns[i] = transport.NewClient(addr, clerkCallTimeout)
		servers[i] = conns[i]
	}
	ck := newClerk(servers)
	ck.conns = conns
	return ck
}

func newClerk(servers []caller) *Clerk {
	ck := new(Clerk)
	ck.servers = servers
	ck.clientId = nrand()
	ck.requestId = 1
	return ck
}

// Close closes the clerk's connections.
func (ck *Clerk) Close() {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	for _, conn := range ck.conns {
		conn.Close()
	}
}

// Get fetches the current value for a key; found is false if the key does
// not exist. It keeps retrying, cycling through the servers (starting
// with the last known leader), until one of them commits the request or
// ctx is done.
func (ck *Clerk) Get(ctx context.Context, key string) (value string, found bool, err error) {
	ck.mu.Lock()
	defer ck.mu.Unlock()

	args := GetArgs{
		Key:       key,
		ClientId:  ck.clientId,
		RequestId: ck.requestId,
	}
	ck.requestId++

	err = ck.retry(ctx, func(server caller) bool {
		reply := GetReply{}
		if !server.Call("KV.Get", &args, &reply) {
			return false
		}
		switch reply.Err {
		case OK:
			value, found = reply.Value, true
			return true
		case ErrNoKey:
			value, found = "", false
			return true
		}
		return false
	})
	return value, found, err
}

// Put sets key to value.
//
// Like Append, it retries until a server commits the request or ctx is
// done. Every retry carries the same (clientId, requestId), so the write
// is applied exactly once however many times it is sent. If ctx ends
// first, the write may or may not have been applied.
func (ck *Clerk) Put(ctx context.Context, key string, value string) error {
	return ck.putAppend(ctx, key, value, "Put")
}

// Append appends value to key's current value ("" if the key is new).
func (ck *Clerk) Append(ctx context.Context, key string, value string) error {
	return ck.putAppend(ctx, key, value, "Append")
}

func (ck *Clerk) putAppend(ctx context.Context, key string, value string, op string) error {
	ck.mu.Lock()
	defer ck.mu.Unlock()

	args := PutAppendArgs{
		Key:       key,
		Value:     value,
		Op:        op,
		RequestId: ck.requestId,
		ClientId:  ck.clientId,
	}
	ck.requestId++

	return ck.retry(ctx, func(server caller) bool {
		reply := PutAppendReply{}
		return server.Call("KV.PutAppend", &args, &reply) && reply.Err == OK
	})
}

// retry calls try on one server after another, starting with the last
// known leader, until it succeeds or ctx is done.
func (ck *Clerk) retry(ctx context.Context, try func(server caller) bool) error {
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if try(ck.servers[ck.leader]) {
			return nil
		}
		ck.leader = (ck.leader + 1) % len(ck.servers)

		if attempt%len(ck.servers) == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(clerkRetryPause):
			}
		}
	}
}
