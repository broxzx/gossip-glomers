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
	n       *maelstrom.Node
	mu      sync.Mutex
	storage map[string][]PartitionLog
	kv      *maelstrom.KV
}

func NewServer() *Server {
	n := maelstrom.NewNode()
	return &Server{
		n:       n,
		mu:      sync.Mutex{},
		storage: make(map[string][]PartitionLog),
		kv:      maelstrom.NewLinKV(n),
	}
}

func (s *Server) handleSend() func(msg maelstrom.Message) error {
	return func(msg maelstrom.Message) error {
		var body SendRequest
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		offset := s.tryAddLog(body.Key, PartitionLog{Value: body.Msg, Committed: false, Id: uuid.NewString()})

		return s.n.Reply(msg, SendResponse{Type: "send_ok", Offset: offset})
	}
}

func (s *Server) tryAddLog(key string, newLog PartitionLog) int {
	s.mu.Lock()
	originalLogs := s.storage[key]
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
			originalLogs = s.tryRead(key)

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
	s.storage[key] = updatedLogs
	s.mu.Unlock()

	return findLogIndex(updatedLogs, newLog)
}

func (s *Server) tryCommitLogs(key string, untilOffset int) {
	original := slices.Clone(s.tryRead(key))
	updated := slices.Clone(original)

	markAsCommitted(untilOffset, updated)

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	err := s.kv.CompareAndSwap(ctx, key, original, updated, true)

	for err != nil {
		original = s.tryRead(key)
		updated = slices.Clone(original)

		markAsCommitted(untilOffset, updated)

		func() {
			ctx, cancel = context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			err = s.kv.CompareAndSwap(ctx, key, original, updated, true)
		}()
	}

	s.mu.Lock()
	s.storage[key] = updated
	s.mu.Unlock()
}

func markAsCommitted(untilOffset int, updated []PartitionLog) {
	for idx := range untilOffset + 1 {
		if idx >= len(updated) {
			return
		}
		if !updated[idx].Committed {
			updated[idx].Committed = true
		}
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

func (s *Server) tryRead(key string) []PartitionLog {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	var logs []PartitionLog
	err := s.kv.ReadInto(ctx, key, &logs)
	for err != nil {
		if maelstrom.ErrorCode(err) == maelstrom.KeyDoesNotExist {
			return make([]PartitionLog, 0)
		}

		func() {
			ctx, cancel = context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			err = s.kv.ReadInto(ctx, key, &logs)
		}()
	}

	return logs
}

func (s *Server) handlePoll() func(msg maelstrom.Message) error {
	return func(msg maelstrom.Message) error {
		var body PollRequest
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		r := make(map[string][][2]int)

		for wantedKey, wantedOffset := range body.Offsets {
			values := s.tryRead(wantedKey)
			s.mu.Lock()
			s.storage[wantedKey] = values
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

func (s *Server) handleListCommittedOffsets() func(msg maelstrom.Message) error {
	return func(msg maelstrom.Message) error {
		var body ListCommittedOffsetsRequest
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		r := make(map[string]int)
		for _, wantedKey := range body.Keys {
			partitionLogs := slices.Clone(s.tryRead(wantedKey))
			s.mu.Lock()
			s.storage[wantedKey] = partitionLogs
			s.mu.Unlock()

			for idx, partitionLog := range slices.Backward(partitionLogs) {
				if partitionLog.Committed {
					r[wantedKey] = idx
					break
				}
			}
		}

		return s.n.Reply(msg, ListCommittedOffsetsResponse{Type: "list_committed_offsets_ok", Offsets: r})
	}
}
