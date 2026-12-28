// Command kvserver runs one server of a raft-kv cluster.
//
//	kvserver -id 0 -cluster host0:7000,host1:7000,host2:7000 -data /var/lib/raft-kv
//
// Start one per machine with the same -cluster list and a different -id.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/Jtech3029/raft-kv/kv"
)

func main() {
	id := flag.Int("id", -1, "this server's index in -cluster (0-based)")
	cluster := flag.String("cluster", "", "comma-separated host:port of every server, in the same order on all of them")
	dataDir := flag.String("data", "", "directory for this server's persistent state")
	listen := flag.String("listen", "", "address to listen on (default: this server's entry in -cluster)")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "usage: kvserver -id N -cluster host:port,host:port,... -data DIR [-listen ADDR]\n")
		flag.PrintDefaults()
	}
	flag.Parse()

	if *cluster == "" || *dataDir == "" || *id < 0 || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	addrs := strings.Split(*cluster, ",")

	node, err := kv.Start(kv.Config{
		Cluster:    addrs,
		ID:         *id,
		DataDir:    *dataDir,
		ListenAddr: *listen,
	})
	if err != nil {
		log.Fatalf("kvserver: %v", err)
	}
	log.Printf("kvserver: server %d of %d listening on %s, data in %s", *id, len(addrs), node.Addr(), *dataDir)

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	sig := <-signals
	log.Printf("kvserver: %v, shutting down", sig)
	node.Close()
}
