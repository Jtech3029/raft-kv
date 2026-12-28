package kv

import (
	"encoding/gob"
	"errors"
	"sync"
	"time"

	"github.com/Jtech3029/raft-kv/raft"
)

// ApplyTimeout is how long a handler waits for its command to be applied
// before telling the client to try another server. Set it before starting
// any server.
var ApplyTimeout = 400 * time.Millisecond

// Op is the command replicated through the Raft log.
type Op struct {
	Key       string
	Value     string
	Op        string // "Get", "Put" or "Append"
	RequestId int64
	ClientId  int64
}

// Server is one replica of the key-value store: a Raft peer plus the
// state machine its log drives.
type Server struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg

	lastClientReq map[int64]int64   // per client: highest request id applied
	kvMap         map[string]string // the key-value state machine
	completeMap   map[int]chan Op   // per log index: handler waiting for it to apply

	done     chan struct{} // closed by Close
	killOnce sync.Once
}

// NewServer starts a replica. peers[] holds a connection to every server
// in the cluster, in the same order on all of them; this server is
// peers[me]. storage holds its Raft state. NewServer returns quickly; the
// long-running work happens in goroutines.
func NewServer(peers []raft.Peer, me int, storage raft.Storage) (*Server, error) {
	// Op travels inside Raft log entries as an interface{} value.
	gob.Register(Op{})

	kv := new(Server)
	kv.me = me

	kv.lastClientReq = make(map[int64]int64)
	kv.kvMap = make(map[string]string)
	kv.completeMap = make(map[int]chan Op)
	kv.done = make(chan struct{})

	kv.applyCh = make(chan raft.ApplyMsg)
	rf, err := raft.Make(peers, me, storage, kv.applyCh)
	if err != nil {
		return nil, err
	}
	kv.rf = rf

	go kv.checkApplyCh()

	return kv, nil
}

// Raft returns the Raft peer underneath this server.
func (kv *Server) Raft() *raft.Raft { return kv.rf }

// Snapshot returns a copy of the key-value data as this server currently
// has it. Unlike Get it does not go through the log, so it may be stale.
func (kv *Server) Snapshot() map[string]string {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	data := make(map[string]string, len(kv.kvMap))
	for key, value := range kv.kvMap {
		data[key] = value
	}
	return data
}

// Close stops the server and its Raft peer.
func (kv *Server) Close() {
	kv.rf.Kill()
	kv.killOnce.Do(func() { close(kv.done) })
}

// Get puts the read through the Raft log, so it is only answered by a
// server that can still reach a majority.
func (kv *Server) Get(args *GetArgs, reply *GetReply) {
	op := Op{
		Key:       args.Key,
		Op:        "Get",
		RequestId: args.RequestId,
		ClientId:  args.ClientId,
	}
	if !kv.propose(op) {
		reply.WrongLeader = true
		return
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	value, found := kv.kvMap[args.Key]
	if !found {
		reply.Err = ErrNoKey
	} else {
		reply.Err = OK
	}
	reply.Value = value
}

func (kv *Server) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	op := Op{
		Key:       args.Key,
		Value:     args.Value,
		Op:        args.Op,
		RequestId: args.RequestId,
		ClientId:  args.ClientId,
	}
	if !kv.propose(op) {
		reply.WrongLeader = true
		return
	}
	reply.Err = OK
}

// Status reports this server's view of the cluster. It is answered
// locally, without going through the log.
func (kv *Server) Status(args *StatusArgs, reply *StatusReply) {
	reply.ID = kv.me
	reply.Term, reply.IsLeader = kv.rf.GetState()
}

// propose puts op in the Raft log and waits for it to be applied. It
// returns false if the client should retry on another server: this one is
// not the leader, lost leadership before the op committed, or could not
// commit it in time.
func (kv *Server) propose(op Op) bool {
	index, _, leader := kv.rf.Start(op)
	if !leader {
		return false
	}

	kv.mu.Lock()
	if kv.lastClientReq[op.ClientId] >= op.RequestId {
		// A retry of a request that has already been applied.
		kv.mu.Unlock()
		return true
	}
	ch := make(chan Op, 1)
	kv.completeMap[index] = ch
	kv.mu.Unlock()

	select {
	case applied := <-ch:
		// If something else was applied at our index, a new leader
		// overwrote our entry.
		return applied.ClientId == op.ClientId && applied.RequestId == op.RequestId
	case <-time.After(ApplyTimeout):
	case <-kv.done:
	}
	kv.mu.Lock()
	if kv.completeMap[index] == ch {
		delete(kv.completeMap, index)
	}
	kv.mu.Unlock()
	return false
}

// checkApplyCh applies committed commands to the state machine in log
// order, skipping writes that were already applied (duplicates from
// client retries), and wakes the handler waiting on that log index.
func (kv *Server) checkApplyCh() {
	for {
		var item raft.ApplyMsg
		select {
		case item = <-kv.applyCh:
		case <-kv.done:
			return
		}

		kv.mu.Lock()
		command := item.Command.(Op)

		if command.RequestId > kv.lastClientReq[command.ClientId] {
			switch command.Op {
			case "Put":
				kv.kvMap[command.Key] = command.Value
			case "Append":
				kv.kvMap[command.Key] += command.Value
			}

			kv.lastClientReq[command.ClientId] = command.RequestId
		}
		if kv.completeMap[item.Index] != nil {
			kv.completeMap[item.Index] <- command
		}

		delete(kv.completeMap, item.Index)
		kv.mu.Unlock()
	}
}

// Service exposes a Server's RPC handlers in the form net/rpc expects.
// Register it under the name "KV".
type Service struct {
	kv *Server
}

func NewService(kv *Server) *Service {
	return &Service{kv: kv}
}

var errStopped = errors.New("kv: server is stopped")

func (s *Service) stopped() bool {
	select {
	case <-s.kv.done:
		return true
	default:
		return false
	}
}

func (s *Service) Get(args *GetArgs, reply *GetReply) error {
	if s.stopped() {
		return errStopped
	}
	s.kv.Get(args, reply)
	return nil
}

func (s *Service) PutAppend(args *PutAppendArgs, reply *PutAppendReply) error {
	if s.stopped() {
		return errStopped
	}
	if args.Op != "Put" && args.Op != "Append" {
		return errors.New("kv: unknown operation " + args.Op)
	}
	s.kv.PutAppend(args, reply)
	return nil
}

func (s *Service) Status(args *StatusArgs, reply *StatusReply) error {
	if s.stopped() {
		return errStopped
	}
	s.kv.Status(args, reply)
	return nil
}
