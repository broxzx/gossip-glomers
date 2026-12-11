package main

import (
	"encoding/json"
	"log"
	"os"
	"slices"
	"sync"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type BroadcastBody struct {
	Type    string `json:"type"`
	Message int    `json:"message"`
}

type BroadcastResponse struct {
	Type string `json:"type"`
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
	var messages []int
	mu := sync.Mutex{}
	nMu := sync.Mutex{}
	var nodes []string

	n.Handle("broadcast", func(msg maelstrom.Message) error {
		var body BroadcastBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		mu.Lock()
		messages = append(messages, body.Message)
		mu.Unlock()

		if msg.Src[0] == 'c' { // message was sent by maelstrom and needs to be broadcasted to other nodes
			nMu.Lock()
			peers := nodes
			nMu.Unlock()
			for _, val := range peers {
				n.Send(val, body)
			}
			return n.Reply(msg, BroadcastResponse{Type: "broadcast_ok"})
		}

		return nil
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		mu.Lock()
		cMessages := slices.Clone(messages)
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
