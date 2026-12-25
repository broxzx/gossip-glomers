package main

import (
	"encoding/json/v2"
	"log"
	"os"
	"slices"
	"sync"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type PartitionLog struct {
	value     int
	committed bool
}

func main() {
	n := maelstrom.NewNode()
	storage := make(map[string][]*PartitionLog)
	mu := sync.Mutex{}

	n.Handle("send", func(msg maelstrom.Message) error {
		var body SendRequest
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		mu.Lock()
		v, ok := storage[body.Key]
		if !ok {
			v = make([]*PartitionLog, 0)
		}

		storage[body.Key] = append(v, &PartitionLog{value: body.Msg, committed: false})
		mu.Unlock()

		return n.Reply(msg, SendResponse{Type: "send_ok", Offset: len(v)})
	})

	n.Handle("poll", func(msg maelstrom.Message) error {
		var body PollRequest
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		r := make(map[string][][2]int)

		for wantedKey, wantedOffset := range body.Offsets {
			r[wantedKey] = make([][2]int, 0)

			mu.Lock()
			values := slices.Clone(storage[wantedKey])
			r[wantedKey] = make([][2]int, 0)

			for idx := wantedOffset; idx < len(values); idx++ {
				r[wantedKey] = append(r[wantedKey], [2]int{idx, values[idx].value})
			}
			mu.Unlock()
		}

		return n.Reply(msg, PollResponse{Type: "poll_ok", Msgs: r})
	})

	n.Handle("commit_offsets", func(msg maelstrom.Message) error {
		var body CommitOffsetsRequest
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		for k, v := range body.Offsets {
			mu.Lock()
			toCommit := slices.Clone(storage[k][:v])
			mu.Unlock()

			for _, commit := range toCommit {
				if !commit.committed {
					commit.committed = true
				}
			}
		}

		return n.Reply(msg, CommitOffsetsResponse{Type: "commit_offsets_ok"})
	})

	n.Handle("list_committed_offsets", func(msg maelstrom.Message) error {
		var body ListCommittedOffsetsRequest
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		r := make(map[string]int)
		for _, wantedKey := range body.Keys {
			mu.Lock()
			partitionLogs := slices.Clone(storage[wantedKey])
			mu.Unlock()

			for idx := len(partitionLogs) - 1; idx > 0; idx-- {
				if partitionLogs[idx].committed {
					r[wantedKey] = idx
					break
				}
			}
		}

		return n.Reply(msg, ListCommittedOffsetsResponse{Type: "list_committed_offsets_ok", Offsets: r})
	})

	if err := n.Run(); err != nil {
		log.Printf("Error: %s", err)
		os.Exit(1)
	}
}
