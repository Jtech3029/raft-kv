// Command kvctl is a client for a raft-kv cluster.
//
//	kvctl -servers host0:7000,host1:7000,host2:7000 put color blue
//	kvctl -servers ... get color
//	kvctl -servers ... append color -green
//	kvctl -servers ... status
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/Jtech3029/raft-kv/kv"
	"github.com/Jtech3029/raft-kv/transport"
)

func usage() {
	fmt.Fprintf(os.Stderr, `usage: kvctl -servers host:port,host:port,... [-timeout 5s] command

commands:
  get KEY            print KEY's value (exit status 1 if there is no such key)
  put KEY VALUE      set KEY to VALUE
  append KEY VALUE   append VALUE to KEY's value
  status             show each server's term and whether it is the leader

The servers can also be given in the KVCTL_SERVERS environment variable.
`)
}

func main() {
	servers := flag.String("servers", os.Getenv("KVCTL_SERVERS"), "comma-separated host:port of the servers")
	timeout := flag.Duration("timeout", 5*time.Second, "give up after this long")
	flag.Usage = usage
	flag.Parse()

	args := flag.Args()
	if *servers == "" || len(args) == 0 {
		usage()
		os.Exit(2)
	}
	addrs := strings.Split(*servers, ",")

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	if args[0] == "status" && len(args) == 1 {
		os.Exit(status(addrs, *timeout))
	}

	clerk := kv.NewClerk(addrs)
	defer clerk.Close()

	var err error
	switch {
	case args[0] == "get" && len(args) == 2:
		var value string
		var found bool
		value, found, err = clerk.Get(ctx, args[1])
		if err == nil && !found {
			fmt.Fprintf(os.Stderr, "kvctl: no such key: %s\n", args[1])
			os.Exit(1)
		}
		if err == nil {
			fmt.Println(value)
		}
	case args[0] == "put" && len(args) == 3:
		err = clerk.Put(ctx, args[1], args[2])
	case args[0] == "append" && len(args) == 3:
		err = clerk.Append(ctx, args[1], args[2])
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "kvctl: no answer from a leader within %v (%v)\n", *timeout, err)
		if args[0] != "get" {
			fmt.Fprintf(os.Stderr, "kvctl: the write may or may not have been applied\n")
		}
		os.Exit(1)
	}
}

// status asks every server for its own view. Returns the exit status: 0
// if exactly one server says it is the leader.
func status(addrs []string, timeout time.Duration) int {
	leaders := 0
	for i, addr := range addrs {
		client := transport.NewClient(addr, timeout)
		var reply kv.StatusReply
		if !client.Call("KV.Status", &kv.StatusArgs{}, &reply) {
			fmt.Printf("%d  %-24s unreachable\n", i, addr)
		} else {
			role := "follower"
			if reply.IsLeader {
				role = "leader"
				leaders++
			}
			fmt.Printf("%d  %-24s %-9s term %d\n", i, addr, role, reply.Term)
		}
		client.Close()
	}
	if leaders != 1 {
		return 1
	}
	return 0
}
