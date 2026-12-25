package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type Server struct {
	n  *maelstrom.Node
	kv *maelstrom.KV
}

func NewServer() *Server {
	node := maelstrom.NewNode()
	kv := maelstrom.NewSeqKV(node)
	return &Server{n: node, kv: kv}
}

func (s *Server) tryRead() (val int, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	val, err = s.kv.ReadInt(ctx, "counter")

	for err != nil {
		if maelstrom.ErrorCode(err) == maelstrom.KeyDoesNotExist {
			return 0, nil
		}

		ctx, cancel = context.WithTimeout(context.Background(), 500*time.Millisecond)
		val, err = s.kv.ReadInt(ctx, "counter")
		cancel()
	}

	return val, err
}

func (s *Server) tryAdd(delta int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	val, err := s.tryRead()
	if err != nil {
		return err
	}

	err = s.kv.CompareAndSwap(ctx, "counter", val, val+delta, true)

	for err != nil && maelstrom.ErrorCode(err) == maelstrom.PreconditionFailed {
		ctx, cancel = context.WithTimeout(context.Background(), 500*time.Millisecond)

		val, err = s.tryRead()
		if err != nil {
			cancel()
			return err
		}

		err = s.kv.CompareAndSwap(ctx, "counter", val, val+delta, true)
		cancel()
	}

	return err
}

func main() {
	s := NewServer()

	s.n.Handle("add", func(msg maelstrom.Message) error {
		var body AddRequest
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		err := s.tryAdd(body.Delta)

		if err != nil {
			return err
		}

		return s.n.Reply(msg, AddResponse{Type: "add_ok"})
	})

	s.n.Handle("read", func(msg maelstrom.Message) error {
		val, err := s.tryRead()

		if err != nil {
			return err
		}

		return s.n.Reply(msg, ReadResponse{Type: "read_ok", Value: val})
	})

	if err := s.n.Run(); err != nil {
		log.Printf("Error: %s", err)
		os.Exit(1)
	}
}
