package main

import (
	"fmt"
	"raft-algorithm/raft"
	"time"
)

// https://thesecretlivesofdata.com/raft/
func main() {
	network := raft.NewNetwork(5)
	cluster := raft.MakeClusterWithNetwork(5, network)

	time.Sleep(2 * time.Second)

	leaderID := raft.FindLeader(cluster, network)
	fmt.Println("Leader is", leaderID)

	fmt.Println("Kill leader", leaderID)
	network.DisableNode(leaderID)

	time.Sleep(2 * time.Second)

	newLeader := raft.FindLeader(cluster, network)
	fmt.Println("New Leader is", newLeader)

	fmt.Println("Kill leader", newLeader)
	network.DisableNode(newLeader)

	time.Sleep(2 * time.Second)

	newLeader = raft.FindLeader(cluster, network)
	fmt.Println("New Leader is", newLeader)

	for {
		time.Sleep(2 * time.Second)
		newLeader = raft.FindLeader(cluster, network)
		fmt.Println("Current Leader is", newLeader)
	}
}
