package main

import (
	"context"
	"encoding/json/v2"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type Server struct {
	n         *maelstrom.Node
	mu        sync.Mutex
	logs      map[string][]PartitionLog
	kv        *maelstrom.KV
	committed map[string]int
}

func NewServer() *Server {
	n := maelstrom.NewNode()
	return &Server{
		n:         n,
		mu:        sync.Mutex{},
		logs:      make(map[string][]PartitionLog),
		kv:        maelstrom.NewLinKV(n),
		committed: make(map[string]int),
	}
}

func (s *Server) handleSend() func(msg maelstrom.Message) error {
	return func(msg maelstrom.Message) error {
		var body SendRequest
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		offset := s.tryAddLog(body.Key, PartitionLog{Value: body.Msg, Id: uuid.NewString()})

		return s.n.Reply(msg, SendResponse{Type: "send_ok", Offset: offset})
	}
}

func (s *Server) tryAddLog(key string, newLog PartitionLog) int {
	s.mu.Lock()
	originalLogs := s.logs[key]
	s.mu.Unlock()

	if originalLogs == nil {
		originalLogs = make([]PartitionLog, 0)
	}

	updatedLogs := append(slices.Clone(originalLogs), newLog)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	err := s.kv.CompareAndSwap(ctx, key, originalLogs, updatedLogs, true)

	for err != nil {
		func() {
			originalLogs = tryRead[[]PartitionLog](s, key)

			if containsLog(originalLogs, newLog) {
				updatedLogs = originalLogs

				err = nil
				return
			}

			updatedLogs = append(slices.Clone(originalLogs), newLog)
			ctx, cancel = context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			err = s.kv.CompareAndSwap(ctx, key, originalLogs, updatedLogs, true)
		}()
	}

	if updatedLogs == nil {
		updatedLogs = make([]PartitionLog, 0)
	}

	s.mu.Lock()
	s.logs[key] = updatedLogs
	s.mu.Unlock()

	return findLogIndex(updatedLogs, newLog)
}

func tryRead[T int | []PartitionLog](s *Server, key string) T {
	for {
		var val T
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		err := s.kv.ReadInto(ctx, key, &val)
		cancel()

		if err == nil {
			return val
		}

		if maelstrom.ErrorCode(err) == maelstrom.KeyDoesNotExist {
			var empty T
			if p, ok := any(&empty).(*[]PartitionLog); ok {
				*p = make([]PartitionLog, 0)
			}
			return empty
		}
	}
}

func (s *Server) handlePoll() func(msg maelstrom.Message) error {
	return func(msg maelstrom.Message) error {
		var body PollRequest
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		r := make(map[string][][2]int)

		for wantedKey, wantedOffset := range body.Offsets {
			values := tryRead[[]PartitionLog](s, wantedKey)
			s.mu.Lock()
			s.logs[wantedKey] = values
			s.mu.Unlock()
			r[wantedKey] = make([][2]int, 0)

			for idx := wantedOffset; idx < len(values); idx++ {
				r[wantedKey] = append(r[wantedKey], [2]int{idx, values[idx].Value})
			}
		}

		return s.n.Reply(msg, PollResponse{Type: "poll_ok", Msgs: r})
	}
}

func (s *Server) handleCommittedOffsets() func(msg maelstrom.Message) error {
	return func(msg maelstrom.Message) error {
		var body CommitOffsetsRequest
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		for k, v := range body.Offsets {
			s.tryCommitLogs(k, v)
		}

		return s.n.Reply(msg, CommitOffsetsResponse{Type: "commit_offsets_ok"})
	}
}

func (s *Server) tryCommitLogs(key string, newOffset int) {
	s.mu.Lock()
	original := s.committed[key]
	s.mu.Unlock()

	if original >= newOffset {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	err := s.kv.CompareAndSwap(ctx, key+"-committed", original, newOffset, true)

	for err != nil {
		original = tryRead[int](s, key+"-committed")

		func() {
			ctx, cancel = context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			err = s.kv.CompareAndSwap(ctx, key+"-committed", original, newOffset, true)
		}()
	}

	s.mu.Lock()
	s.committed[key] = newOffset
	s.mu.Unlock()
}

func (s *Server) handleListCommittedOffsets() func(msg maelstrom.Message) error {
	return func(msg maelstrom.Message) error {
		var body ListCommittedOffsetsRequest
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		r := make(map[string]int)
		for _, wantedKey := range body.Keys {
			keyOffset := tryRead[int](s, wantedKey+"-committed")
			if keyOffset == 0 {
				continue
			}
			r[wantedKey] = keyOffset
			s.mu.Lock()
			s.committed[wantedKey] = keyOffset
			s.mu.Unlock()
		}

		return s.n.Reply(msg, ListCommittedOffsetsResponse{Type: "list_committed_offsets_ok", Offsets: r})
	}
}

func containsLog(logs []PartitionLog, want PartitionLog) bool {
	for _, log := range logs {
		if log.Id == want.Id {
			return true
		}
	}

	return false
}

func findLogIndex(logs []PartitionLog, want PartitionLog) int {
	for idx, log := range slices.Backward(logs) {
		if log.Id == want.Id {
			return idx
		}
	}

	return -1
}
