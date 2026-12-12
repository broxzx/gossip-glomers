package main

import (
	"encoding/json"
	"log"
	"os"
	"slices"
	"sync"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type BroadcastBody struct {
	Type    string `json:"type"`
	Message int    `json:"message"`
}

type BroadcastResponse struct {
	Type string `json:"type"`
}

type BroadcastNodeResponse struct {
	Type    string `json:"type"`
	Message int    `json:"message"`
}

type RpcReadResponse struct {
	Type     string `json:"type"`
	Messages []int  `json:"messages"`
}

type TopologyResponse struct {
	Type string `json:"type"`
}

func main() {
	n := maelstrom.NewNode()
	messages := make(map[int]bool)
	queue := make(map[string][]int)
	var nodes []string

	mu := sync.Mutex{}
	nMu := sync.Mutex{}
	qMu := sync.Mutex{}

	n.Handle("broadcast", func(msg maelstrom.Message) error {
		var body BroadcastBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}
		broadcastValue := body.Message

		mu.Lock()
		messages[broadcastValue] = true
		mu.Unlock()

		if msg.Src[0] == 'c' { // message was sent by maelstrom and needs to be broadcasted to other nodes
			nMu.Lock()
			peers := nodes
			nMu.Unlock()

			qMu.Lock()
			for _, val := range peers {
				queue[val] = append(queue[val], broadcastValue)
			}
			qMu.Unlock()

			return n.Reply(msg, BroadcastResponse{Type: "broadcast_ok"})
		}

		return n.Reply(msg, BroadcastNodeResponse{Type: "broadcast_node_ok", Message: broadcastValue})
	})

	go func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for range ticker.C {
			qMu.Lock()
			cloneQueue := make(map[string][]int)

			for key, values := range queue {
				cloneQueue[key] = slices.Clone(values)
			}
			qMu.Unlock()

			for key, values := range cloneQueue {
				for _, value := range values {
					_ = n.RPC(key, BroadcastBody{Type: "broadcast", Message: value}, func(msg maelstrom.Message) error {
						if msg.Type() == "broadcast_node_ok" {
							var responseNodeBody BroadcastNodeResponse
							if err := json.Unmarshal(msg.Body, &responseNodeBody); err != nil {
								return err
							}

							qMu.Lock()
							queue[key] = removeItem(queue[msg.Src], responseNodeBody.Message)
							qMu.Unlock()
						}
						return nil
					})
				}
			}
		}
	}()

	n.Handle("read", func(msg maelstrom.Message) error {
		mu.Lock()
		var cMessages []int

		for key, value := range messages {
			if value {
				cMessages = append(cMessages, key)
			}
		}

		mu.Unlock()
		return n.Reply(msg, RpcReadResponse{Type: "read_ok", Messages: cMessages})
	})

	n.Handle("topology", func(msg maelstrom.Message) error {
		nMu.Lock()
		var newNodes []string
		for _, val := range n.NodeIDs() {
			if val != n.ID() {
				newNodes = append(newNodes, val)
			}
		}
		nodes = newNodes
		nMu.Unlock()

		return n.Reply(msg, TopologyResponse{Type: "topology_ok"})
	})

	if err := n.Run(); err != nil {
		log.Printf("Error: %s", err)
		os.Exit(1)
	}
}

func removeItem(arr []int, item int) []int {
	for idx, val := range arr {
		if item == val {
			return append(arr[:idx], arr[idx+1:]...)
		}
	}

	return arr
}
