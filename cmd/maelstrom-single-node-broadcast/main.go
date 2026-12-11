package main

import (
	"encoding/json"
	"log"
	"os"
	"slices"
	"sync"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type broadcastBody struct {
	Type    string `json:"type"`
	Message int    `json:"message"`
}

type broadcastResponse struct {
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

	n.Handle("broadcast", func(msg maelstrom.Message) error {
		var body broadcastBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		mu.Lock()
		messages = append(messages, body.Message)
		mu.Unlock()

		return n.Reply(msg, broadcastResponse{Type: "broadcast_ok"})
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		mu.Lock()
		cMessages := slices.Clone(messages)
		mu.Unlock()
		return n.Reply(msg, RpcReadResponse{Type: "read_ok", Messages: cMessages})
	})

	n.Handle("topology", func(msg maelstrom.Message) error {
		return n.Reply(msg, TopologyResponse{Type: "topology_ok"})
	})

	if err := n.Run(); err != nil {
		log.Printf("Error: %s", err)
		os.Exit(1)
	}
}
