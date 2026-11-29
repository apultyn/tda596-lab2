package mr

import (
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type Coordinator struct {
	// Your definitions here.
	inputFiles  []string
	mTasks      []Task
	mu          sync.Mutex
	nReduce     int
	reducePhase bool // false map phase, true reducePhase
	rTasks      []Task
}

type TaskStatus int

const (
	Waiting TaskStatus = iota
	Working
	Done
)

type Task struct {
	status  TaskStatus
	timeout time.Time
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	ret := false

	// check if all map tasks are done
	if !c.reducePhase { // In map phase

		var phase = true
		var t = time.Now()
		for id := range c.mTasks {

			switch c.mTasks[id].status {

			case Waiting:
				phase = false
			case Done:
			case Working:
				{

					var b = true
					for p := 0; p < c.nReduce; p++ {
						var fileName = fmt.Sprintf("mr-%d-%d", id, p)

						if _, err := os.Stat(fileName); errors.Is(err, os.ErrNotExist) {
							// file does not exist
							phase, b = false, false
							// compare current time to timeout and allows another worker
							if t.After(c.mTasks[id].timeout) {
								c.mTasks[id].status = Waiting
							}
							break
						}
					}
					if b {
						c.mTasks[id].status = Done
					}

				}

			}

		}
		c.reducePhase = phase

	} else { // In reduce phase
		var done = true
		var t = time.Now()
		for id := range c.rTasks {

			switch c.rTasks[id].status {

			case Waiting:
				done = false
			case Done:
			case Working:
				{
					// check for output file
					var fileName = fmt.Sprintf("mr-out-%d", id)

					if _, err := os.Stat(fileName); errors.Is(err, os.ErrNotExist) {
						// file does not exist
						done = false
						// compare current time to timeout and allows another worker
						if t.After(c.rTasks[id].timeout) {
							c.rTasks[id].status = Waiting
						}
					} else {
						// file exists
						c.rTasks[id].status = Done
					}
				}
			}

		}
		ret = done
	}

	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {

	c := Coordinator{
		inputFiles: files,
		// TaskStatus defaults to Waiting
		mTasks:      make([]Task, len(files)),
		nReduce:     nReduce,
		reducePhase: false,
		rTasks:      make([]Task, nReduce),
	}

	c.server()
	return &c
}

func (c *Coordinator) GetTask(args *RequestTaskArgs, rep *RequestTaskReply) error {
	// lock until task is given
	c.mu.Lock()
	defer c.mu.Unlock()
	// check for maptask until reduce phase
	for !c.reducePhase { //map phase
		for id := range c.mTasks {
			if c.mTasks[id].status == Waiting {
				// Change task status
				c.mTasks[id].status = Working
				c.mTasks[id].timeout = time.Now().Add(10 * time.Second)
				// create reply
				rep.TaskID = id
				rep.Filename = c.inputFiles[id]
				rep.TaskType = MapTask
				rep.NReduce = c.nReduce
				return nil
			}
		}

		// no task assigned, wait
		time.Sleep(time.Millisecond * 10)
	}

	for true {
		var exit = true
		for id := range c.rTasks {
			// check if all tasks are done
			exit = exit && c.rTasks[id].status == Done
			if c.rTasks[id].status == Waiting {
				// change task status
				c.rTasks[id].status = Working
				c.rTasks[id].timeout = time.Now().Add(10 * time.Second)
				// create reply
				rep.TaskID = id
				rep.TaskType = ReduceTask
				rep.NMap = len(c.inputFiles)
				return nil
			}
		}

		if exit {
			return errors.New("No new tasks")
		}
		time.Sleep(time.Millisecond * 10)
	}

	return errors.New("No new tasks")
}
