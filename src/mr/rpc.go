package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"fmt"
	"os"
	"strconv"
)

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

type TaskType int

const (
	MapTask TaskType = iota
	ReduceTask
	WaitTask
	ExitTask
)

type RequestTaskArgs struct {
	JobID string
}

type RequestTaskReply struct {
	TaskType    TaskType
	TaskID      int
	JobID       string
	Attempt     uint64
	Filename    string
	NMap        int
	NReduce     int
	MapAttempts []uint64
}

func attemptPath(jobID string, taskType TaskType, taskID int, attempt uint64) string {
	return fmt.Sprintf("mr-attempt-%s-%d-%d-%d", jobID, taskType, taskID, attempt)
}

func mapOutput(base string, partition int) string {
	return fmt.Sprintf("%s-%d", base, partition)
}

func reduceOutput(taskID int) string {
	return fmt.Sprintf("mr-out-%d", taskID)
}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	if socket := os.Getenv("MR_COORDINATOR_SOCKET"); socket != "" {
		return socket
	}
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
