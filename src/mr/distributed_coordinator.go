package mr

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"
)

// DistributedConfig selects the local directories used by the coordinator.
// An empty Inputs list resumes the job already stored in StateDir.
type DistributedConfig struct {
	StateDir, OutputDir string
	Inputs              []string
	NReduce             int
	Speculate           bool
}

type jobInput struct {
	Name, Path string
	Size       int64
}

type taskAttempt struct {
	ID          uint64
	Worker      string
	Started     time.Time
	Deadline    time.Time
	PausedAt    time.Time
	Remaining   time.Duration
	Speculative bool
}

type reduceCommit struct {
	Attempt   uint64
	Worker    string
	Stage     string
	Digest    string
	Published bool
}

type distributedTask struct {
	Attempts []taskAttempt
	Map      *mapLocation
	Reduce   *reduceCommit
	Duration time.Duration
}

type jobState struct {
	ID          string
	OutputDir   string
	Inputs      []jobInput
	Maps        []distributedTask
	Reduces     []distributedTask
	NextAttempt uint64
}

type progressSample struct {
	At       time.Time
	Stage    string
	Fraction float64
}

// DistributedCoordinator serves a single job, including its terminal status.
type DistributedCoordinator struct {
	mu        sync.Mutex
	state     jobState
	stateDir  string
	speculate bool
	resumedAt time.Time
	lastSeen  map[string]time.Time
	progress  map[uint64]progressSample
	failed    error
}

func (c *DistributedCoordinator) Handler() http.Handler {
	mux := http.NewServeMux()
	serveControl(mux, "/task", func(body io.Reader) (interface{}, error) {
		var req taskPoll
		if err := json.NewDecoder(body).Decode(&req); err != nil {
			return nil, err
		}
		return c.assign(req, time.Now())
	})
	serveControl(mux, "/attempt", func(body io.Reader) (interface{}, error) {
		var req attemptReport
		if err := json.NewDecoder(body).Decode(&req); err != nil {
			return nil, err
		}
		return c.report(req, time.Now())
	})
	serveControl(mux, "/location", func(body io.Reader) (interface{}, error) {
		var req locationRequest
		if err := json.NewDecoder(body).Decode(&req); err != nil {
			return nil, err
		}
		return c.locate(req)
	})
	mux.HandleFunc("/input", c.serveInput)
	mux.HandleFunc("/output", c.receiveOutput)
	return mux
}

func (c *DistributedCoordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.failed == nil && c.doneLocked()
}

func (c *DistributedCoordinator) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.failed
}

func (c *DistributedCoordinator) doneLocked() bool {
	for _, task := range c.state.Reduces {
		if task.Reduce == nil || !task.Reduce.Published {
			return false
		}
	}
	return true
}

func (c *DistributedCoordinator) tasks(kind TaskType) []distributedTask {
	switch kind {
	case MapTask:
		return c.state.Maps
	case ReduceTask:
		return c.state.Reduces
	default:
		return nil
	}
}

func (c *DistributedCoordinator) task(ref attemptRef) *distributedTask {
	tasks := c.tasks(ref.Kind)
	if ref.Job != c.state.ID || ref.Task < 0 || ref.Task >= len(tasks) {
		return nil
	}
	return &tasks[ref.Task]
}

func (task *distributedTask) attempt(ref attemptRef) *taskAttempt {
	if task == nil {
		return nil
	}
	for i := range task.Attempts {
		a := &task.Attempts[i]
		if a.ID == ref.Attempt && a.Worker == ref.Worker {
			return a
		}
	}
	return nil
}

func (c *DistributedCoordinator) assign(req taskPoll, now time.Time) (assignment, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.failed != nil {
		return assignment{}, c.failed
	}
	reply := assignment{attemptRef: attemptRef{Job: c.state.ID, Kind: WaitTask}}
	if !validSessionID(req.Worker) || (req.Job != "" && req.Job != c.state.ID) {
		return reply, nil
	}
	if c.doneLocked() {
		reply.Kind = ExitTask
		return reply, nil
	}
	c.lastSeen[req.Worker] = now

	// An RPC retry gets the existing assignment. Paused reducers can run a
	// recovery map while waiting for their missing input.
	for _, kind := range []TaskType{MapTask, ReduceTask} {
		for id, task := range c.tasks(kind) {
			for _, a := range task.Attempts {
				if a.Worker == req.Worker && a.PausedAt.IsZero() {
					return c.assignment(kind, id, a), nil
				}
			}
		}
	}

	mapsReady := true
	for id, task := range c.state.Maps {
		if task.Map != nil {
			continue
		}
		mapsReady = false
		if !c.hasLiveAttempt(task, now) {
			return c.startAttempt(MapTask, id, req.Worker, now, false)
		}
	}

	if mapsReady {
		for id, task := range c.state.Reduces {
			for i, a := range task.Attempts {
				if a.Worker == req.Worker && !a.PausedAt.IsZero() {
					a.PausedAt = time.Time{}
					a.Deadline = now.Add(a.Remaining)
					task.Attempts[i] = a
					return c.assignment(ReduceTask, id, a), c.saveLocked()
				}
			}
		}
		for id, task := range c.state.Reduces {
			if task.Reduce == nil && !c.hasLiveAttempt(task, now) {
				return c.startAttempt(ReduceTask, id, req.Worker, now, false)
			}
		}
	}
	if c.speculate {
		if kind, id, ok := c.straggler(now, mapsReady); ok {
			return c.startAttempt(kind, id, req.Worker, now, true)
		}
	}

	return reply, nil
}

func (c *DistributedCoordinator) hasLiveAttempt(task distributedTask, now time.Time) bool {
	for _, a := range task.Attempts {
		if c.live(a, now) {
			return true
		}
	}
	return false
}

func (c *DistributedCoordinator) live(a taskAttempt, now time.Time) bool {
	if now.Before(c.resumedAt.Add(time.Second)) {
		return true // Allow workers to reconnect before replacing old attempts.
	}
	if a.PausedAt.IsZero() {
		return now.Before(a.Deadline)
	}
	last := c.lastSeen[a.Worker]
	if last.Before(a.PausedAt) {
		last = a.PausedAt
	}
	return now.Before(last.Add(taskTimeout))
}

func (c *DistributedCoordinator) startAttempt(kind TaskType, id int, worker string, now time.Time, speculative bool) (assignment, error) {
	task := &c.tasks(kind)[id]
	if !speculative {
		c.clearAttempts(task)
	}
	c.state.NextAttempt++
	a := taskAttempt{
		ID: c.state.NextAttempt, Worker: worker, Started: now,
		Deadline: now.Add(taskTimeout), Speculative: speculative,
	}
	task.Attempts = append(task.Attempts, a)
	if err := c.saveLocked(); err != nil {
		return assignment{}, err
	}
	log.Printf("assigned kind=%d task=%d attempt=%d worker=%s speculative=%t", kind, id, a.ID, worker, speculative)
	return c.assignment(kind, id, a), nil
}

func (c *DistributedCoordinator) assignment(kind TaskType, id int, a taskAttempt) assignment {
	reply := assignment{
		attemptRef: attemptRef{Job: c.state.ID, Worker: a.Worker, Kind: kind, Task: id, Attempt: a.ID},
		NReduce:    len(c.state.Reduces),
	}
	if kind == MapTask {
		reply.Filename = c.state.Inputs[id].Name
	} else {
		reply.Partitions = make([]mapLocation, len(c.state.Maps))
		for i, task := range c.state.Maps {
			if task.Map != nil {
				reply.Partitions[i] = *task.Map
			}
		}
	}
	return reply
}

func (c *DistributedCoordinator) clearAttempts(task *distributedTask) {
	for _, a := range task.Attempts {
		delete(c.progress, a.ID)
	}
	task.Attempts = nil
}

func (c *DistributedCoordinator) report(req attemptReport, now time.Time) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failed != nil {
		return false, c.failed
	}

	task := c.task(req.attemptRef)
	if task != nil && req.Outcome == "map" && task.Map != nil {
		return task.Map.Attempt == req.Attempt && task.Map.Worker == req.Worker, nil
	}
	a := task.attempt(req.attemptRef)
	if a == nil {
		return false, nil
	}
	c.lastSeen[req.Worker] = now

	switch req.Outcome {
	case "":
		if !a.PausedAt.IsZero() || req.Progress < 0 || req.Progress > 1 {
			return false, nil
		}
		c.progress[a.ID] = progressSample{At: now, Stage: req.Stage, Fraction: req.Progress}
		return true, nil
	case "map":
		if req.Kind != MapTask || !peerAddress(req.Address) {
			return false, nil
		}
		task.Map = &mapLocation{Attempt: a.ID, Worker: a.Worker, Address: req.Address}
		task.Duration = now.Sub(a.Started)
		c.clearAttempts(task)
		if err := c.saveLocked(); err != nil {
			return false, err
		}
		log.Printf("committed map task=%d attempt=%d worker=%s", req.Task, req.Attempt, req.Worker)
		return true, nil
	case "pause":
		if req.Kind != ReduceTask {
			return false, nil
		}
		if a.PausedAt.IsZero() {
			a.PausedAt = now
			a.Remaining = a.Deadline.Sub(now)
			if a.Remaining < 0 {
				// Exhausted attempts can be replaced as soon as the input is ready.
				a.Remaining = 0
			}
			delete(c.progress, a.ID)
			return true, c.saveLocked()
		}
		return true, nil
	case "failed":
		for i, other := range task.Attempts {
			if other.ID == a.ID {
				task.Attempts = append(task.Attempts[:i], task.Attempts[i+1:]...)
				break
			}
		}
		delete(c.progress, req.Attempt)
		return true, c.saveLocked()
	default:
		return false, nil
	}
}

func (c *DistributedCoordinator) locate(req locationRequest) (locationReply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failed != nil {
		return locationReply{}, c.failed
	}
	a := c.task(req.attemptRef).attempt(req.attemptRef)
	if req.Kind != ReduceTask || req.Map < 0 || req.Map >= len(c.state.Maps) || a == nil || !a.PausedAt.IsZero() {
		return locationReply{}, nil
	}
	task := &c.state.Maps[req.Map]
	if task.Map != nil && task.Map.Attempt == req.Observed {
		log.Printf("lost map task=%d attempt=%d worker=%s, requested by reduce task=%d", req.Map, req.Observed, task.Map.Worker, req.Task)
		task.Map = nil
		task.Duration = 0
		if err := c.saveLocked(); err != nil {
			return locationReply{}, err
		}
	}
	return locationReply{Active: true, Location: task.Map}, nil
}

func (c *DistributedCoordinator) serveInput(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	ref, err := readAttemptQuery(r.URL.Query(), MapTask)
	if err != nil {
		http.Error(w, "invalid input request", http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	a := c.task(ref).attempt(ref)
	if a == nil {
		c.mu.Unlock()
		w.WriteHeader(http.StatusConflict)
		return
	}
	path := c.state.Inputs[ref.Task].Path
	c.mu.Unlock()
	http.ServeFile(w, r, path)
}

func (c *DistributedCoordinator) String() string {
	return fmt.Sprintf("job %s", c.state.ID)
}
