package main

import (
	"log"
	"os"
)

func main() {
	s := NewServer()

	s.n.Handle("send", s.handleSend())
	s.n.Handle("poll", s.handlePoll())
	s.n.Handle("commit_offsets", s.handleCommittedOffsets())
	s.n.Handle("list_committed_offsets", s.handleListCommittedOffsets())

	if err := s.n.Run(); err != nil {
		log.Printf("Error: %s", err)
		os.Exit(1)
	}
}
