package mr

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/rpc"
	"os"
	"reflect"
	"sync"
	"syscall"
	"time"
)

const checkpointFile = "mr-checkpoint.json"
const taskTimeout = 10 * time.Second

type Coordinator struct {
	mu         sync.Mutex
	state      jobState
	socketLock *os.File
}

type taskState struct {
	Attempt  uint64
	Deadline time.Time
	Done     bool
}

type jobState struct {
	ID          string
	InputFiles  []string
	MapTasks    []taskState
	ReduceTasks []taskState
}

func (s jobState) done() bool {
	return tasksDone(s.MapTasks) && tasksDone(s.ReduceTasks)
}

func tasksDone(tasks []taskState) bool {
	for _, task := range tasks {
		if !task.Done {
			return false
		}
	}
	return true
}

func readCheckpoint() (jobState, error) {
	var state jobState
	data, err := os.ReadFile(checkpointFile)
	if err != nil {
		return state, err
	}
	if err := json.Unmarshal(data, &state); err != nil {
		return state, err
	}
	if state.ID == "" || len(state.InputFiles) != len(state.MapTasks) {
		return state, fmt.Errorf("invalid job state")
	}
	return state, nil
}

func (c *Coordinator) saveCheckpoint() error {
	file, err := os.CreateTemp(".", "mr-checkpoint-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()

	if err := json.NewEncoder(file).Encode(c.state); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), checkpointFile)
}

func (s jobState) outputsPresent() bool {
	for id := range s.ReduceTasks {
		if _, err := os.Stat(reduceOutput(id)); err != nil {
			return false
		}
	}
	return true
}

func loadJob(files []string, nReduce int) (jobState, error) {
	state, err := readCheckpoint()
	switch {
	case err == nil:
		sameJob := reflect.DeepEqual(state.InputFiles, files) && len(state.ReduceTasks) == nReduce
		if !state.done() {
			if !sameJob {
				return jobState{}, fmt.Errorf("unfinished checkpoint belongs to a job with different inputs or reducer count")
			}
			return state, nil
		}
		if sameJob && state.outputsPresent() {
			return state, nil
		}
	case !errors.Is(err, os.ErrNotExist):
		return jobState{}, err
	}

	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return jobState{}, err
	}
	return jobState{
		ID:          hex.EncodeToString(id[:]),
		InputFiles:  files,
		MapTasks:    make([]taskState, len(files)),
		ReduceTasks: make([]taskState, nReduce),
	}, nil
}

// Example is an example RPC handler.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// Done is called periodically by main/mrcoordinator.go.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := c.recordCompletedTasks(); err != nil {
		log.Printf("recording task completion: %v", err)
		return false
	}
	return c.state.done()
}

func (c *Coordinator) currentPhase() (TaskType, []taskState) {
	if !tasksDone(c.state.MapTasks) {
		return MapTask, c.state.MapTasks
	}
	return ReduceTask, c.state.ReduceTasks
}

// recordCompletedTasks checks worker results before looking for expired assignments.
// Attempt-specific paths keep results from superseded assignments out of the job.
func (c *Coordinator) recordCompletedTasks() error {
	taskType, tasks := c.currentPhase()
	for id, task := range tasks {
		if task.Attempt == 0 || task.Done {
			continue
		}

		result := attemptPath(c.state.ID, taskType, id, task.Attempt)
		if taskType == MapTask {
			result += ".done"
		}
		if _, err := os.Stat(result); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return err
		}

		if taskType == ReduceTask {
			if err := publishReduceOutput(result, reduceOutput(id)); err != nil {
				return err
			}
		}

		tasks[id].Done = true
		if err := c.saveCheckpoint(); err != nil {
			tasks[id] = task
			return err
		}
		if taskType == ReduceTask {
			os.Remove(result)
		}
	}
	return nil
}

// Keep the staged result until completion is checkpointed. It can then be
// published again if the coordinator crashes between the rename and checkpoint.
func publishReduceOutput(staged, output string) error {
	pending := staged + ".publish"
	if err := os.Link(staged, pending); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	defer os.Remove(pending)
	return os.Rename(pending, output)
}

func MakeCoordinator(files []string, nReduce int) *Coordinator {
	socket := coordinatorSock()
	lock, err := os.OpenFile(socket+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		log.Fatalf("open coordinator lock: %v", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		log.Fatalf("lock coordinator socket %q: %v", socket, err)
	}

	state, err := loadJob(files, nReduce)
	if err != nil {
		log.Fatalf("load coordinator checkpoint: %v", err)
	}
	c := &Coordinator{state: state, socketLock: lock}
	if err := c.saveCheckpoint(); err != nil {
		log.Fatalf("save coordinator checkpoint: %v", err)
	}

	// A killed coordinator can leave its socket pathname behind.
	if err := os.Remove(socket); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Fatalf("remove old coordinator socket: %v", err)
	}
	listener, err := net.Listen("unix", socket)
	if err != nil {
		log.Fatalf("listen on coordinator socket: %v", err)
	}
	server := rpc.NewServer()
	if err := server.Register(c); err != nil {
		log.Fatalf("register coordinator: %v", err)
	}
	go server.Accept(listener)
	return c
}

func (c *Coordinator) GetTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	reply.JobID = c.state.ID
	if args.JobID != "" && args.JobID != c.state.ID {
		reply.TaskType = ExitTask
		return nil
	}
	if err := c.recordCompletedTasks(); err != nil {
		return fmt.Errorf("record task completion: %w", err)
	}
	if c.state.done() {
		reply.TaskType = ExitTask
		return nil
	}

	taskType, tasks := c.currentPhase()
	now := time.Now()
	for id, task := range tasks {
		if task.Done || now.Before(task.Deadline) {
			continue
		}

		tasks[id] = taskState{Attempt: task.Attempt + 1, Deadline: now.Add(taskTimeout)}
		// Record the assignment before the worker can begin using it.
		if err := c.saveCheckpoint(); err != nil {
			tasks[id] = task
			return fmt.Errorf("checkpoint task assignment: %w", err)
		}

		reply.TaskType = taskType
		reply.TaskID = id
		reply.Attempt = tasks[id].Attempt
		if taskType == MapTask {
			reply.Filename = c.state.InputFiles[id]
			reply.NReduce = len(c.state.ReduceTasks)
		} else {
			reply.NMap = len(c.state.MapTasks)
			reply.MapAttempts = make([]uint64, reply.NMap)
			for mapID, mapTask := range c.state.MapTasks {
				reply.MapAttempts[mapID] = mapTask.Attempt
			}
		}
		return nil
	}

	reply.TaskType = WaitTask
	return nil
}
