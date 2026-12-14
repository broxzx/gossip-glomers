package main

import (
	"encoding/json"
	"maps"
	"slices"
	"sync"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type Server struct {
	n        *maelstrom.Node
	mu       sync.Mutex
	queue    map[string][]int
	nodes    []string
	messages map[int]struct{}
}

func NewServer() *Server {
	return &Server{n: maelstrom.NewNode(), mu: sync.Mutex{}, queue: make(map[string][]int), messages: make(map[int]struct{})}
}

func (s *Server) addNodes() {
	s.mu.Lock()
	var newNodes []string
	for _, val := range s.n.NodeIDs() {
		if val != s.n.ID() {
			newNodes = append(newNodes, val)
		}
	}
	s.nodes = newNodes
	s.mu.Unlock()
}

func (s *Server) broadcastHandler() func(msg maelstrom.Message) error {
	return func(msg maelstrom.Message) error {
		var body BroadcastBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}
		messageValue := body.Message

		s.mu.Lock()
		s.messages[messageValue] = struct{}{}
		peers := s.nodes

		for _, val := range peers {
			s.queue[val] = append(s.queue[val], messageValue)
		}
		s.mu.Unlock()

		return s.n.Reply(msg, BroadcastResponse{Type: "broadcast_ok"})

	}
}

func (s *Server) broadcastToNodesHandler() func(msg maelstrom.Message) error {
	return func(msg maelstrom.Message) error {
		var body BulkBroadcastBody
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}
		messages := body.Messages

		s.mu.Lock()
		for _, message := range messages {
			s.messages[message] = struct{}{}
		}
		s.mu.Unlock()

		return s.n.Reply(msg, BroadcastNodeResponse{Type: "broadcast_node_ok", Messages: messages})
	}
}

func (s *Server) readHandler() func(msg maelstrom.Message) error {
	return func(msg maelstrom.Message) error {
		s.mu.Lock()
		var cMessages []int

		for key := range s.messages {
			cMessages = append(cMessages, key)
		}

		s.mu.Unlock()
		return s.n.Reply(msg, RpcReadResponse{Type: "read_ok", Messages: cMessages})
	}
}

func (s *Server) topologyHandler() func(msg maelstrom.Message) error {
	return func(msg maelstrom.Message) error {
		s.addNodes()

		return s.n.Reply(msg, TopologyResponse{Type: "topology_ok"})
	}
}

func (s *Server) scheduledBroadcaster(d time.Duration) {
	go func() {
		ticker := time.NewTicker(d)
		defer ticker.Stop()
		for range ticker.C {
			s.mu.Lock()
			keys := slices.Collect(maps.Keys(s.queue))
			s.mu.Unlock()

			for _, key := range keys {
				_ = s.broadcastQueueValues(key)
			}
		}
	}()
}

func (s *Server) broadcastQueueValues(key string) error {
	s.mu.Lock()
	messages := slices.Clone(s.queue[key])
	s.mu.Unlock()

	if len(messages) == 0 {
		return nil
	}

	return s.n.RPC(key, BulkBroadcastBody{Type: "bulk_broadcast", Messages: messages}, func(msg maelstrom.Message) error {
		if msg.Type() == "broadcast_node_ok" {
			var responseBody BroadcastNodeResponse
			if err := json.Unmarshal(msg.Body, &responseBody); err != nil {
				return err
			}

			s.mu.Lock()
			for _, val := range responseBody.Messages {
				s.queue[key] = removeItem(s.queue[key], val)
			}
			s.mu.Unlock()
		}
		return nil
	})
}

func removeItem(arr []int, item int) []int {
	for idx, val := range arr {
		if item == val {
			return append(arr[:idx], arr[idx+1:]...)
		}
	}

	return arr
}
