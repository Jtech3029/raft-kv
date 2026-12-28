// Package raft implements the Raft consensus algorithm: leader election,
// log replication and persistence.
//
//	rf, err := Make(peers, me, storage, applyCh)  create a Raft server
//	rf.Start(command) (index, term, isLeader)     start agreement on a new log entry
//	rf.GetState() (term, isLeader)                current term, and whether rf thinks it leads
//	rf.Kill()                                     stop the server
//
// Each time an entry is committed, every peer sends an ApplyMsg for it on
// its applyCh, in log order.
package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// Timing. The defaults suit servers on one network. To change them, set
// them before the first call to Make; every server in a cluster should use
// the same values.
var (
	// How often the leader sends heartbeats.
	HeartbeatInterval = 50 * time.Millisecond

	// A server that hears nothing from a leader for this long starts an
	// election. Each wait is random, between one and two times this value,
	// so that servers rarely time out together.
	ElectionTimeout = 150 * time.Millisecond

	// How often a server checks for newly committed entries to apply.
	ApplyInterval = 10 * time.Millisecond
)

// Peer is a connection to one other Raft server. Call sends an RPC and
// waits for the reply; it returns false if the request or the reply was
// lost, the server is unreachable, or it took too long. It must always
// return eventually.
type Peer interface {
	Call(method string, args interface{}, reply interface{}) bool
}

// Storage holds a server's persistent state. Save must not return until
// the state is durable: Raft replies to RPCs on the strength of it.
type Storage interface {
	Save(state []byte) error
	Load() ([]byte, error) // nil or empty if nothing was ever saved
}

// as each Raft peer becomes aware that successive log entries are
// committed, the peer sends an ApplyMsg to the service on the same
// server, via the applyCh passed to Make().
type ApplyMsg struct {
	Index       int
	Command     interface{}
	UseSnapshot bool   // unused: snapshots are not implemented
	Snapshot    []byte // unused: snapshots are not implemented
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu      sync.Mutex
	peers   []Peer // peers[me] is never called and may be nil
	storage Storage
	me      int // index into peers[]

	currentTerm int
	votedFor    int
	commitIndex int
	lastApplied int

	isLeader bool

	log          []LogEntry // log[0] is a dummy entry, so real entries start at index 1
	lastLogIndex int        // index of our last log entry
	lastLogTerm  int        // term of our last log entry

	heardHeartbeat bool // set by AppendEntries, cleared by heartbeat()
	applyCh        chan ApplyMsg

	dead bool          // set by Kill; protected by mu
	done chan struct{} // closed by Kill
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.isLeader
}

// Status is a snapshot of a server's state, for monitoring and debugging.
type Status struct {
	Term        int
	VotedFor    int // -1 if it has not voted in this term
	IsLeader    bool
	CommitIndex int
	LastApplied int
	Log         []LogEntry // Log[i] is the entry at index i+1
}

// Status returns a snapshot of this server's state.
func (rf *Raft) Status() Status {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return Status{
		Term:        rf.currentTerm,
		VotedFor:    rf.votedFor,
		IsLeader:    rf.isLeader,
		CommitIndex: rf.commitIndex,
		LastApplied: rf.lastApplied,
		Log:         append([]LogEntry(nil), rf.log[1:]...),
	}
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// must be called with rf.mu held.
func (rf *Raft) persist() {
	if rf.dead {
		return // a killed server must not overwrite its successor's state
	}
	w := new(bytes.Buffer)
	e := gob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log) // the whole log, not just the committed part
	data := w.Bytes()
	if err := rf.storage.Save(data); err != nil {
		// Carrying on would mean promising things (a vote, an entry)
		// that a restart would forget.
		panic(fmt.Sprintf("raft: cannot persist state: %v", err))
	}
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) error {
	if len(data) == 0 {
		return nil // first boot: nothing saved yet, keep the defaults from Make
	}
	var currentTerm, votedFor int
	var log []LogEntry
	d := gob.NewDecoder(bytes.NewBuffer(data))
	if err := d.Decode(&currentTerm); err != nil {
		return err
	}
	if err := d.Decode(&votedFor); err != nil {
		return err
	}
	if err := d.Decode(&log); err != nil {
		return err
	}
	if len(log) == 0 {
		return fmt.Errorf("saved log is missing its first entry")
	}
	rf.currentTerm, rf.votedFor, rf.log = currentTerm, votedFor, log

	// these are derived from the log, so rebuild them
	rf.lastLogIndex = len(rf.log) - 1
	rf.lastLogTerm = rf.log[rf.lastLogIndex].Term
	return nil
}

// RequestVote RPC arguments structure.
type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// RequestVote RPC reply structure.
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// RequestVote RPC handler.
func (rf *Raft) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead {
		return
	}

	// Only vote for a candidate whose log is at least as up-to-date
	// as ours (section 5.4.1): a higher last term wins, and with equal
	// last terms the longer log wins.
	upToDate := args.LastLogTerm > rf.lastLogTerm ||
		(args.LastLogTerm == rf.lastLogTerm && args.LastLogIndex >= rf.lastLogIndex)

	if args.Term >= rf.currentTerm {
		if args.Term == rf.currentTerm {
			if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
				rf.currentTerm = args.Term
				rf.votedFor = args.CandidateId
				rf.persist()
				rf.isLeader = false
				rf.heardHeartbeat = true // granting a vote resets our timeout
				reply.Term = args.Term
				reply.VoteGranted = true
				return
			}
		} else {
			if upToDate {
				rf.currentTerm = args.Term
				rf.votedFor = args.CandidateId
				rf.persist()
				rf.isLeader = false
				rf.heardHeartbeat = true // granting a vote resets our timeout
				reply.Term = args.Term
				reply.VoteGranted = true
				return
			}
			// Newer term but the candidate's log is behind ours:
			// still adopt the term, but don't vote for it.
			rf.currentTerm = args.Term
			rf.votedFor = -1
			rf.persist()
			rf.isLeader = false
		}
	}
	reply.Term = rf.currentTerm
	reply.VoteGranted = false
}

// a single entry in the Raft log.
type LogEntry struct {
	Term    int
	Command interface{}
}

// AppendEntries RPC arguments structure.
type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	Entries      []LogEntry // empty for a heartbeat
	LeaderCommit int        // leader's commitIndex
}

// AppendEntries RPC reply structure.
type AppendEntriesReply struct {
	Term    int
	Success bool
}

func (rf *Raft) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead {
		return
	}

	// The leader is in a newer term: adopt it.
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1 // new term, we haven't voted in it yet
		rf.persist()
	}

	// A valid AppendEntries from the current leader resets the
	// election timeout (this is what keeps heartbeat() from
	// starting an election) and means we are not the leader.
	if args.Term == rf.currentTerm {
		rf.heardHeartbeat = true
		rf.isLeader = false
	}

	// Tell the sender our (possibly updated) term so a stale
	// leader can step down.
	reply.Term = rf.currentTerm

	// Ignore entries from a leader of an old term.
	if args.Term < rf.currentTerm {
		reply.Success = false
		return
	}

	// Nothing to append: this was just a heartbeat.
	if len(args.Entries) == 0 {
		return
	}

	// args.Entries is the leader's whole log, dummy entry included,
	// so args.Entries[i] belongs at rf.log[i]. Scan for the first
	// index where our log differs from the leader's.
	for i := 1; i < len(args.Entries); i++ {
		if i >= len(rf.log) {
			// Past the end of our log: append the rest.
			rf.log = append(rf.log, args.Entries[i:]...)
			rf.persist()
			break
		}
		if rf.log[i].Term != args.Entries[i].Term {
			// Mismatch: everything from here on in our log is wrong.
			// Drop it and take the leader's entries instead.
			rf.log = append(rf.log[:i], args.Entries[i:]...)
			rf.persist()
			break
		}
		// Same index and term: same entry, keep going.
	}
	// If we never broke out, every entry the leader sent already
	// matches ours. Our log may be longer (a newer RPC got here
	// first), and we keep those extra entries.

	rf.lastLogIndex = len(rf.log) - 1
	rf.lastLogTerm = rf.log[rf.lastLogIndex].Term

	// Our log now matches the leader's up to len(args.Entries)-1,
	// so we can commit as far as the leader has, but no further
	// than what we know matches.
	if args.LeaderCommit > rf.commitIndex {
		matched := len(args.Entries) - 1
		if args.LeaderCommit < matched {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = matched
		}
		// applier() will send the ApplyMsg(s)
	}

	reply.Success = true
}

// send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// returns true if the RPC was delivered and answered.
func (rf *Raft) sendRequestVote(server int, args RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// send an AppendEntries RPC to a server (same rules as sendRequestVote).
func (rf *Raft) sendAppendEntries(server int, args AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

// sendHeartbeats runs in the background until the server is killed.
// Every HeartbeatInterval it checks whether we are the leader. If so, it sends an
// AppendEntries heartbeat to every other server; otherwise it just
// keeps checking.
func (rf *Raft) sendHeartbeats() {
	for !rf.killed() {
		time.Sleep(HeartbeatInterval)

		rf.mu.Lock()
		if !rf.isLeader {
			rf.mu.Unlock()
			continue
		}
		// Send the whole log and our commit index with every heartbeat,
		// so a follower that missed an earlier message (dropped RPC,
		// disconnect, restart) catches up within one heartbeat.
		entries := make([]LogEntry, len(rf.log))
		copy(entries, rf.log)
		args := AppendEntriesArgs{
			Term:         rf.currentTerm,
			LeaderId:     rf.me,
			Entries:      entries,
			LeaderCommit: rf.commitIndex,
		}
		rf.mu.Unlock()

		for server := range rf.peers {
			if server == rf.me {
				continue
			}
			go func(server int) {
				var reply AppendEntriesReply
				ok := rf.sendAppendEntries(server, args, &reply)
				if !ok {
					return // RPC lost; the next heartbeat will try again
				}

				rf.mu.Lock()
				defer rf.mu.Unlock()

				// Someone is in a newer term: adopt it and stop being leader.
				if reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.votedFor = -1 // new term, we haven't voted in it yet
					rf.persist()
					rf.isLeader = false
					return
				}
			}(server)
		}
	}
}

// applier runs in the background until the server is killed.
// Whenever commitIndex moves past lastApplied, it sends an ApplyMsg
// for each newly committed entry, in order, on applyCh.
func (rf *Raft) applier() {
	for !rf.killed() {
		time.Sleep(ApplyInterval)

		rf.mu.Lock()
		var msgs []ApplyMsg
		for rf.lastApplied < rf.commitIndex {
			rf.lastApplied++
			msgs = append(msgs, ApplyMsg{
				Index:   rf.lastApplied,
				Command: rf.log[rf.lastApplied].Command,
			})
		}

		// If we're the leader and just committed something new, tell
		// the followers so they can commit and apply it too. Send the
		// whole log along with it: a follower only trusts LeaderCommit
		// for entries it has just checked against the leader's.
		var args AppendEntriesArgs
		tellFollowers := rf.isLeader && len(msgs) > 0
		if tellFollowers {
			entries := make([]LogEntry, len(rf.log))
			copy(entries, rf.log)
			args = AppendEntriesArgs{
				Term:         rf.currentTerm,
				LeaderId:     rf.me,
				Entries:      entries,
				LeaderCommit: rf.commitIndex,
			}
		}
		rf.mu.Unlock()

		if tellFollowers {
			rf.sendLogToAll(args)
		}

		// Send without holding the lock: applyCh blocks until the
		// service reads it, and the service may call GetState first.
		for _, msg := range msgs {
			select {
			case rf.applyCh <- msg:
			case <-rf.done:
				return
			}
		}
	}
}

// sendLogToAll sends args to every other server and steps down if
// any of them reports a newer term.
func (rf *Raft) sendLogToAll(args AppendEntriesArgs) {
	for server := range rf.peers {
		if server == rf.me {
			continue
		}
		go func(server int) {
			var reply AppendEntriesReply
			ok := rf.sendAppendEntries(server, args, &reply)
			if !ok {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.votedFor = -1
				rf.persist()
				rf.isLeader = false
			}
		}(server)
	}
}

// heartbeat runs in the background until the server is killed.
// Each round it sleeps for a random election timeout. If no
// AppendEntries arrived during that window, it starts an election.
func (rf *Raft) heartbeat() {
	for !rf.killed() {
		timeout := ElectionTimeout + time.Duration(rand.Int63n(int64(ElectionTimeout)))
		time.Sleep(timeout)

		rf.mu.Lock()
		if !rf.isLeader && !rf.heardHeartbeat {
			go rf.startElection()
		}
		rf.heardHeartbeat = false // reset for the next window
		rf.mu.Unlock()
	}
}

// startElection becomes a candidate for a new term and asks
// every other server for its vote.
func (rf *Raft) startElection() {
	rf.mu.Lock()
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.persist()
	term := rf.currentTerm // remember which election this is

	args := RequestVoteArgs{
		Term:         term,
		CandidateId:  rf.me,
		LastLogIndex: rf.lastLogIndex,
		LastLogTerm:  rf.lastLogTerm,
	}
	rf.mu.Unlock()

	votes := 1 // our own vote; protected by rf.mu

	for server := range rf.peers {
		if server == rf.me {
			continue // we already voted for ourselves
		}
		go func(server int) {
			var reply RequestVoteReply
			ok := rf.sendRequestVote(server, args, &reply)
			if !ok {
				return // RPC lost; the next timeout will retry
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			// Someone is in a newer term: adopt it and stop being leader.
			// Since rf.currentTerm != term after this, the majority
			// check below can no longer succeed for this election.
			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.votedFor = -1 // new term, we haven't voted in it yet
				rf.persist()
				rf.isLeader = false
				return
			}

			if reply.VoteGranted {
				votes++
				// majority = more than half of all servers
				if votes > len(rf.peers)/2 &&
					rf.currentTerm == term && !rf.isLeader {
					rf.isLeader = true
				}
			}
		}(server)
	}
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// Only the leader accepts new commands.
	if rf.dead || !rf.isLeader {
		return -1, rf.currentTerm, false
	}

	// Append the command to our own log.
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	rf.persist()
	rf.lastLogIndex = len(rf.log) - 1
	rf.lastLogTerm = rf.currentTerm
	index := rf.lastLogIndex
	term := rf.currentTerm // remember which term this entry belongs to

	// Send our whole log to every follower. Copy it first: the args
	// are encoded on another goroutine, and rf.log may change after
	// we unlock.
	entries := make([]LogEntry, len(rf.log))
	copy(entries, rf.log)
	args := AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}

	acks := 1 // we already have the entry; protected by rf.mu

	for server := range rf.peers {
		if server == rf.me {
			continue
		}
		go func(server int) {
			var reply AppendEntriesReply
			ok := rf.sendAppendEntries(server, args, &reply)
			if !ok {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			// Someone is in a newer term: adopt it and stop being leader.
			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.votedFor = -1
				rf.persist()
				rf.isLeader = false
				return
			}

			if reply.Success {
				acks++
				// Majority has the entry, and we're still leader of the
				// term it was created in: it is committed.
				if acks > len(rf.peers)/2 &&
					rf.currentTerm == term && rf.isLeader &&
					index > rf.commitIndex {
					rf.commitIndex = index
					// applier() will send the ApplyMsg(s)
				}
			}
		}(server)
	}

	return index, term, true
}

// Kill stops the server: its background goroutines exit, it stops
// answering RPCs and it never writes to its storage again, so a new
// server can be started on the same storage. Safe to call more than once.
func (rf *Raft) Kill() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if !rf.dead {
		rf.dead = true
		rf.isLeader = false
		close(rf.done)
	}
}

func (rf *Raft) killed() bool {
	select {
	case <-rf.done:
		return true
	default:
		return false
	}
}

// Make creates a Raft server. peers[] holds a connection to every server
// in the cluster, in the same order on all of them; this server is
// peers[me]. storage holds this server's persistent state, including
// whatever it saved before a crash. applyCh is where committed entries
// are delivered. Make returns quickly; the work happens in goroutines.
func Make(peers []Peer, me int, storage Storage, applyCh chan ApplyMsg) (*Raft, error) {
	rf := &Raft{}
	rf.peers = peers
	rf.storage = storage
	rf.me = me

	rf.currentTerm = 0
	rf.votedFor = -1
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.isLeader = false
	rf.log = []LogEntry{{Term: 0}} // dummy entry at index 0
	rf.lastLogIndex = 0
	rf.lastLogTerm = 0
	rf.heardHeartbeat = false
	rf.applyCh = applyCh
	rf.done = make(chan struct{})

	// initialize from state persisted before a crash
	saved, err := storage.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: cannot load saved state: %v", err)
	}
	if err := rf.readPersist(saved); err != nil {
		return nil, fmt.Errorf("raft: saved state is corrupt: %v", err)
	}

	go rf.heartbeat()
	go rf.sendHeartbeats()
	go rf.applier()

	return rf, nil
}
