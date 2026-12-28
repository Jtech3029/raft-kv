package kv

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/Jtech3029/raft-kv/raft"
	"github.com/Jtech3029/raft-kv/transport"
)

// How long one Raft RPC to a peer may take.
const peerCallTimeout = time.Second

// Config describes one server of a cluster.
type Config struct {
	// Cluster is the address (host:port) of every server, this one
	// included. It must be the same list, in the same order, on every
	// server, and must not change once the cluster has started.
	Cluster []string

	// ID is this server's index in Cluster.
	ID int

	// DataDir is where this server keeps its Raft state. Each server
	// needs its own, and must be restarted with the same one.
	DataDir string

	// ListenAddr is the address to listen on. Defaults to Cluster[ID].
	ListenAddr string

	// For tests: a listener to use instead of opening ListenAddr, and a
	// hook to put something between this server and its peers.
	listener net.Listener
	wrapPeer func(to int, peer raft.Peer) raft.Peer
}

// Node is a running server: a key-value replica listening on the network.
type Node struct {
	server *Server
	rpc    *transport.Server
	peers  []*transport.Client
}

// Start starts a server and returns once it is listening.
func Start(cfg Config) (*Node, error) {
	if cfg.ID < 0 || cfg.ID >= len(cfg.Cluster) {
		return nil, fmt.Errorf("kv: id %d is not in a cluster of %d servers", cfg.ID, len(cfg.Cluster))
	}
	if cfg.DataDir == "" {
		return nil, fmt.Errorf("kv: no data directory given")
	}
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return nil, err
	}

	ln := cfg.listener
	if ln == nil {
		addr := cfg.ListenAddr
		if addr == "" {
			addr = cfg.Cluster[cfg.ID]
		}
		var err error
		ln, err = net.Listen("tcp", addr)
		if err != nil {
			return nil, err
		}
	}

	node := &Node{}
	peers := make([]raft.Peer, len(cfg.Cluster))
	for i, addr := range cfg.Cluster {
		if i == cfg.ID {
			continue
		}
		client := transport.NewClient(addr, peerCallTimeout)
		node.peers = append(node.peers, client)
		peers[i] = client
		if cfg.wrapPeer != nil {
			peers[i] = cfg.wrapPeer(i, client)
		}
	}

	storage := raft.NewFileStorage(filepath.Join(cfg.DataDir, "raft-state"))
	server, err := NewServer(peers, cfg.ID, storage)
	if err != nil {
		ln.Close()
		return nil, err
	}
	node.server = server

	node.rpc = transport.NewServer(ln)
	if err := node.rpc.Register("Raft", raft.NewService(server.Raft())); err != nil {
		node.Close()
		return nil, err
	}
	if err := node.rpc.Register("KV", NewService(server)); err != nil {
		node.Close()
		return nil, err
	}
	go node.rpc.Serve()

	return node, nil
}

// Addr is the address the node is listening on.
func (n *Node) Addr() net.Addr { return n.rpc.Addr() }

// Close stops the node. Its state stays in its data directory, and a new
// node started there carries on from it.
func (n *Node) Close() {
	n.rpc.Close()
	n.server.Close()
	for _, peer := range n.peers {
		peer.Close()
	}
}
