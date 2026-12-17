package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"sync"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()
	kv := maelstrom.NewSeqKV(n)
	mu := sync.Mutex{}

	n.Handle("add", func(msg maelstrom.Message) error {
		var body AddRequest
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		mu.Lock()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		val, _ := kv.ReadInt(ctx, "counter")
		err := kv.CompareAndSwap(ctx, "counter", val, val+body.Delta, true)

		for err != nil && maelstrom.ErrorCode(err) == maelstrom.PreconditionFailed {
			ctx, cancel = context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			err = kv.CompareAndSwap(ctx, "counter", val, val+body.Delta, true)
		}

		mu.Unlock()

		return n.Reply(msg, AddResponse{Type: "add_ok"})
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		mu.Lock()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		val, err := kv.ReadInt(ctx, "counter")

		for err != nil {
			if maelstrom.ErrorCode(err) == maelstrom.KeyDoesNotExist {
				return n.Reply(msg, ReadResponse{Type: "read_ok", Value: 0})
			}

			val, err = kv.ReadInt(ctx, "counter")
		}

		mu.Unlock()
		return n.Reply(msg, ReadResponse{Type: "read_ok", Value: val})
	})

	if err := n.Run(); err != nil {
		log.Printf("Error: %s", err)
		os.Exit(1)
	}
}
