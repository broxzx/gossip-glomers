package main

import (
	"log"
	"os"
	"time"
)

func main() {
	s := NewServer()

	s.n.Handle("broadcast", s.broadcastHandler())
	s.n.Handle("bulk_broadcast", s.broadcastToNodesHandler())
	s.n.Handle("read", s.readHandler())
	s.n.Handle("topology", s.topologyHandler())

	s.scheduledBroadcaster(time.Second)

	if err := s.n.Run(); err != nil {
		log.Printf("Error: %s", err)
		os.Exit(1)
	}
}
