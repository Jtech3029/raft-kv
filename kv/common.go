// Package kv is a replicated key-value store built on Raft.
package kv

const (
	OK       = "OK"
	ErrNoKey = "ErrNoKey"
)

type Err string

// Put or Append
type PutAppendArgs struct {
	Key   string
	Value string
	Op    string // "Put" or "Append"

	// (ClientId, RequestId) identifies the request so that a retry
	// is applied at most once.
	RequestId int64
	ClientId  int64
}

type PutAppendReply struct {
	WrongLeader bool
	Err         Err
}

type GetArgs struct {
	Key string

	RequestId int64
	ClientId  int64
}

type GetReply struct {
	WrongLeader bool
	Err         Err
	Value       string
}

type StatusArgs struct{}

type StatusReply struct {
	ID       int
	Term     int
	IsLeader bool
}
