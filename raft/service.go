package raft

import "errors"

// Service exposes a Raft server's RPC handlers in the form net/rpc
// expects. Register it under the name "Raft".
type Service struct {
	rf *Raft
}

func NewService(rf *Raft) *Service {
	return &Service{rf: rf}
}

var errStopped = errors.New("raft: server is stopped")

func (s *Service) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error {
	if s.rf.killed() {
		return errStopped
	}
	s.rf.RequestVote(args, reply)
	return nil
}

func (s *Service) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	if s.rf.killed() {
		return errStopped
	}
	s.rf.AppendEntries(args, reply)
	return nil
}
