package mr

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

var (
	errSuperseded = errors.New("attempt was superseded")
	errMissingMap = errors.New("shuffle is waiting for a replacement map")
)

type distributedWorker struct {
	id, coordinator, address, dir string
	client                        *http.Client
	mapf                          func(string, string) []KeyValue
	reducef                       func(string, []string) string
}

type attemptProgress struct {
	mu       sync.Mutex
	stage    string
	fraction float64
}

func (p *attemptProgress) set(stage string, fraction float64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stage, p.fraction = stage, fraction
}

func (p *attemptProgress) report(ref attemptRef) attemptReport {
	p.mu.Lock()
	defer p.mu.Unlock()
	return attemptReport{attemptRef: ref, Stage: p.stage, Progress: p.fraction}
}

func runDistributedWorker(coordinator string, mapf func(string, string) []KeyValue, reducef func(string, []string) string) error {
	if !peerAddress(coordinator) {
		return fmt.Errorf("invalid MR_COORD_ADDR %q", coordinator)
	}
	listen := os.Getenv("MR_WORKER_LISTEN")
	if listen == "" {
		listen = "127.0.0.1:0"
	}
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	defer listener.Close()

	address := os.Getenv("MR_WORKER_ADVERTISE")
	if address == "" {
		address = listener.Addr().String()
	}
	if !peerAddress(address) {
		return errors.New("set MR_WORKER_ADVERTISE to a reachable host:port")
	}
	id, err := newSessionID()
	if err != nil {
		return err
	}
	base := os.Getenv("MR_WORK_DIR")
	if base != "" {
		if err := os.MkdirAll(base, 0700); err != nil {
			return err
		}
	}
	dir, err := os.MkdirTemp(base, "mr-worker-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	defer transport.CloseIdleConnections()

	worker := distributedWorker{
		id: id, dir: dir, coordinator: coordinator, address: address,
		client: &http.Client{Transport: transport, Timeout: 3 * time.Second},
		mapf:   mapf, reducef: reducef,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/partition", worker.servePartition)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	defer server.Close()
	go func() {
		if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
			log.Printf("worker partition listener: %v", err)
		}
	}()
	log.Printf("worker %s serving partitions at %s", id, address)
	return worker.run(context.Background())
}

func (w *distributedWorker) run(ctx context.Context) error {
	poll := taskPoll{Worker: w.id}
	for {
		var work assignment
		if err := w.retryControl(ctx, "/task", poll, &work); err != nil {
			return err
		}
		if poll.Job != "" && work.Job != poll.Job {
			log.Printf("waiting for coordinator to resume job %s", poll.Job)
			if err := waitContext(ctx, time.Second); err != nil {
				return err
			}
			continue
		}
		poll.Job = work.Job
		switch work.Kind {
		case ExitTask:
			return nil
		case WaitTask:
			if err := waitContext(ctx, pollInterval); err != nil {
				return err
			}
		case MapTask, ReduceTask:
			w.execute(ctx, work)
		default:
			return fmt.Errorf("unknown task kind %d", work.Kind)
		}
	}
}

func (w *distributedWorker) execute(parent context.Context, work assignment) {
	ctx, cancel := context.WithCancel(parent)
	progress := attemptProgress{stage: "starting"}
	reported := make(chan struct{})
	go func() {
		defer close(reported)
		ticker := time.NewTicker(reportInterval)
		defer ticker.Stop()
		for {
			var active bool
			err := controlCall(ctx, w.client, w.coordinator, "/attempt", progress.report(work.attemptRef), &active)
			if err == nil && !active {
				cancel()
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()

	var err error
	switch work.Kind {
	case MapTask:
		err = w.mapTask(ctx, work, &progress)
	case ReduceTask:
		err = w.reduceTask(ctx, work, &progress)
	}
	cancel()
	<-reported

	if err == nil || errors.Is(err, errSuperseded) || errors.Is(err, context.Canceled) {
		return
	}
	outcome := "failed"
	if errors.Is(err, errMissingMap) {
		outcome = "pause"
	} else {
		log.Printf("kind=%d task=%d attempt=%d failed: %v", work.Kind, work.Task, work.Attempt, err)
	}
	var accepted bool
	if err := w.retryControl(parent, "/attempt", attemptReport{attemptRef: work.attemptRef, Outcome: outcome}, &accepted); err != nil {
		log.Printf("report task %d attempt %d: %v", work.Task, work.Attempt, err)
	}
}

func (w *distributedWorker) mapTask(ctx context.Context, work assignment, progress *attemptProgress) error {
	progress.set("input", 0)
	address := endpoint(w.coordinator, "/input", attemptQuery(work.attemptRef))
	var input []byte
	err := retryOperation(ctx, func() error {
		response, err := w.get(ctx, address)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		return responseStatus(response, func() error {
			input, err = io.ReadAll(response.Body)
			return err
		})
	})
	if err != nil {
		return err
	}

	progress.set("map", 0.1)
	pairs := w.mapf(work.Filename, string(input))
	if err := ctx.Err(); err != nil {
		return err
	}
	progress.set("partition", 0.6)
	err = writeMapOutput(pairs, work.NReduce, func(i int) string {
		return w.partitionPath(work.attemptRef, i)
	}, func(i int) {
		progress.set("partition", 0.6+0.35*float64(i)/float64(work.NReduce))
	})
	if err != nil {
		return err
	}

	var accepted bool
	err = w.retryControl(ctx, "/attempt", attemptReport{
		attemptRef: work.attemptRef, Address: w.address, Outcome: "map",
	}, &accepted)
	if err == nil && !accepted {
		return errSuperseded
	}
	return err
}

func (w *distributedWorker) reduceTask(ctx context.Context, work assignment, progress *attemptProgress) error {
	progress.set("shuffle", 0)
	var pairs []KeyValue
	for mapID, location := range work.Partitions {
		cache := filepath.Join(w.dir, fmt.Sprintf("shuffle-%s-%d-%d", work.Job, work.Task, mapID))
		if _, err := os.Stat(cache); errors.Is(err, os.ErrNotExist) {
			if err := w.fetchPartition(ctx, work, mapID, location, cache); err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
		var err error
		pairs, err = readPartition(pairs, cache)
		if err != nil {
			return err
		}
		progress.set("shuffle", 0.5*float64(mapID+1)/float64(len(work.Partitions)))
	}

	progress.set("sort", 0.5)
	output := filepath.Join(w.dir, fmt.Sprintf("output-%s-%d-%d", work.Job, work.Task, work.Attempt))
	defer os.Remove(output)
	err := writeReduceOutput(output, pairs, w.reducef, func(fraction float64) error {
		progress.set("reduce", 0.55+0.4*fraction)
		return ctx.Err()
	})
	if err != nil {
		return err
	}
	progress.set("upload", 0.95)
	return retryOperation(ctx, func() error {
		return w.upload(ctx, work.attemptRef, output)
	})
}

func (w *distributedWorker) fetchPartition(ctx context.Context, work assignment, mapID int, location mapLocation, cache string) error {
	for {
		if location.Attempt != 0 {
			ref := attemptRef{Job: work.Job, Worker: location.Worker, Task: mapID, Attempt: location.Attempt}
			query := attemptQuery(ref)
			query.Set("partition", strconv.Itoa(work.Task))
			address := endpoint(location.Address, "/partition", query)
			for tries := 0; tries < 3; tries++ {
				err := w.downloadPartition(ctx, address, cache)
				if err == nil {
					return nil
				}
				var diskError *os.PathError
				if errors.As(err, &diskError) {
					return err
				}
				if err := waitContext(ctx, 100*time.Millisecond); err != nil {
					return err
				}
			}
		}
		var reply locationReply
		err := w.retryControl(ctx, "/location", locationRequest{
			attemptRef: work.attemptRef, Map: mapID, Observed: location.Attempt,
		}, &reply)
		if err != nil {
			return err
		}
		if !reply.Active {
			return errSuperseded
		}
		if reply.Location == nil {
			return errMissingMap
		}
		location = *reply.Location
	}
}

func (w *distributedWorker) get(ctx context.Context, address string) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return nil, err
	}
	return w.client.Do(request)
}

func (w *distributedWorker) downloadPartition(ctx context.Context, address, cache string) error {
	response, err := w.get(ctx, address)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	return responseStatus(response, func() error {
		return writeTaskFile(cache, func(file io.Writer) error {
			b, err := io.Copy(file, response.Body)
			if err == nil && response.ContentLength >= 0 && b != response.ContentLength {
				return io.ErrUnexpectedEOF
			}
			return err
		})
	})
}

func (w *distributedWorker) partitionPath(ref attemptRef, partition int) string {
	return filepath.Join(w.dir, fmt.Sprintf("map-%s-%d-%d-%d", ref.Job, ref.Task, ref.Attempt, partition))
}

func (w *distributedWorker) servePartition(writer http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	ref, err := readAttemptQuery(r.URL.Query(), MapTask)
	partition, partitionErr := strconv.Atoi(r.URL.Query().Get("partition"))
	if err != nil || partitionErr != nil || partition < 0 || ref.Worker != w.id {
		writer.WriteHeader(http.StatusNotFound)
		return
	}
	http.ServeFile(writer, r, w.partitionPath(ref, partition))
}

func (w *distributedWorker) upload(ctx context.Context, ref attemptRef, filename string) error {
	file, err := os.Open(filename)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	var body io.Reader = file
	if info.Size() == 0 {
		body = http.NoBody
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint(w.coordinator, "/output", attemptQuery(ref)), body)
	if err != nil {
		return err
	}
	req.ContentLength = info.Size()
	response, err := w.client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	return responseStatus(response, func() error { return nil })
}

func responseStatus(response *http.Response, success func() error) error {
	switch response.StatusCode {
	case http.StatusOK, http.StatusNoContent:
		return success()
	case http.StatusConflict:
		return errSuperseded
	default:
		return fmt.Errorf("HTTP %s from %s", response.Status, response.Request.URL.Path)
	}
}

func (w *distributedWorker) retryControl(ctx context.Context, path string, args, reply interface{}) error {
	return retryOperation(ctx, func() error {
		return controlCall(ctx, w.client, w.coordinator, path, args, reply)
	})
}

func retryOperation(ctx context.Context, operation func() error) error {
	delay := 100 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := operation()
		if err == nil || errors.Is(err, errSuperseded) {
			return err
		}
		if err := waitContext(ctx, delay); err != nil {
			return err
		}
		if delay < 800*time.Millisecond {
			delay *= 2
		}
	}
}

func waitContext(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
