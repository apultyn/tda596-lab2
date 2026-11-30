package main

import (
	"flag"
	"log"
	"net"
	"net/http"
	"time"

	"6.5840/mr"
)

func main() {
	address := flag.String("addr", "127.0.0.1:1234", "coordinator TCP listen address")
	state := flag.String("state-dir", "mr-state", "local checkpoint directory")
	output := flag.String("output-dir", "", "local directory for mr-out-* (default . for new jobs)")
	reducers := flag.Int("reduce", 0, "number of reduce tasks (default 10 for new jobs)")
	speculate := flag.Bool("speculate", true, "enable progress-based backup attempts")
	flag.Parse()

	listener, err := net.Listen("tcp", *address)
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()
	coordinator, err := mr.OpenDistributedCoordinator(mr.DistributedConfig{
		StateDir: *state, OutputDir: *output, Inputs: flag.Args(), NReduce: *reducers, Speculate: *speculate,
	})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("%s listening on %s", coordinator, listener.Addr())
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		announced := false
		for range ticker.C {
			if err := coordinator.Err(); err != nil {
				log.Fatal(err)
			}
			if !announced && coordinator.Done() {
				log.Printf("%s complete", coordinator)
				announced = true
			}
		}
	}()
	server := &http.Server{Handler: coordinator.Handler(), ReadHeaderTimeout: 3 * time.Second}
	log.Fatal(server.Serve(listener))
}
