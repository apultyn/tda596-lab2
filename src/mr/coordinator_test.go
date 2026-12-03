package mr

import (
	"os"
	"reflect"
	"testing"
	"time"
)

func TestCoordinatorResumesMapPhase(t *testing.T) {
	useTempWorkDir(t)
	files := []string{"first.txt", "second.txt"}
	c := loadTestCoordinator(t, files, 1)
	first := requestTask(t, c, "", MapTask)
	if first.TaskID != 0 || first.Attempt != 1 || first.Filename != files[0] {
		t.Fatalf("first map assignment = %+v", first)
	}
	writeTestFile(t, testAttemptPath(first)+".done", "")
	second := requestTask(t, c, first.JobID, MapTask)
	if second.TaskID != 1 || second.Attempt != 1 || second.Filename != files[1] {
		t.Fatalf("second map assignment = %+v", second)
	}
	// This mapper published a partition before the coordinator went down.
	writeTestFile(t, mapOutput(testAttemptPath(second), 0), "")
	deadline := c.state.MapTasks[1].Deadline

	c = loadTestCoordinator(t, files, 1)
	if c.state.ID != first.JobID || !c.state.MapTasks[0].Done {
		t.Fatalf("restart lost the job or completed map: %+v", c.state)
	}
	if task := c.state.MapTasks[1]; task.Done || task.Attempt != second.Attempt || !task.Deadline.Equal(deadline) {
		t.Fatalf("restart lost the in-flight map assignment: %+v", task)
	}
	requestTask(t, c, first.JobID, WaitTask)

	writeTestFile(t, testAttemptPath(second)+".done", "")
	reduce := requestTask(t, c, first.JobID, ReduceTask)
	if reduce.NMap != len(files) || !reflect.DeepEqual(reduce.MapAttempts, []uint64{first.Attempt, second.Attempt}) {
		t.Fatalf("reduce assignment lost accepted map attempts: %+v", reduce)
	}
}

func TestCoordinatorIgnoresSupersededMapAfterRestart(t *testing.T) {
	useTempWorkDir(t)
	files := []string{"input.txt"}
	c := loadTestCoordinator(t, files, 1)
	first := requestTask(t, c, "", MapTask)
	// Expire the persisted assignment without waiting ten seconds.
	c.state.MapTasks[first.TaskID].Deadline = time.Now().Add(-time.Second)
	if err := c.saveCheckpoint(); err != nil {
		t.Fatal(err)
	}

	c = loadTestCoordinator(t, files, 1)
	retry := requestTask(t, c, first.JobID, MapTask)
	if retry.TaskID != first.TaskID || retry.Attempt != first.Attempt+1 {
		t.Fatalf("retry = %+v, original assignment = %+v", retry, first)
	}

	writeTestFile(t, testAttemptPath(first)+".done", "")
	c = loadTestCoordinator(t, files, 1)
	requestTask(t, c, first.JobID, WaitTask)
	if c.state.MapTasks[first.TaskID].Done {
		t.Fatal("restart accepted a superseded map attempt")
	}

	writeTestFile(t, testAttemptPath(retry)+".done", "")
	reduce := requestTask(t, c, first.JobID, ReduceTask)
	if !reflect.DeepEqual(reduce.MapAttempts, []uint64{retry.Attempt}) {
		t.Fatalf("reduce assignment uses the wrong map attempt: %+v", reduce)
	}
}

func TestCoordinatorRecoversInterruptedReducePublication(t *testing.T) {
	for _, crashPoint := range []string{"before rename", "after rename"} {
		t.Run(crashPoint, func(t *testing.T) {
			useTempWorkDir(t)
			c := loadTestCoordinator(t, nil, 1)
			reduce := requestTask(t, c, "", ReduceTask)
			staged, output := testAttemptPath(reduce), reduceOutput(reduce.TaskID)
			const want = "apple 2\n"
			writeTestFile(t, staged, want)

			// Leave the checkpoint at the assigned reduce task in both cases.
			if crashPoint == "before rename" {
				if err := os.Link(staged, staged+".publish"); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := publishReduceOutput(staged, output); err != nil {
					t.Fatal(err)
				}
			}

			c = loadTestCoordinator(t, nil, 1)
			if !c.Done() {
				t.Fatal("restart did not finish publishing the staged reduce result")
			}
			if got := readTestFile(t, output); got != want {
				t.Fatalf("final output = %q, want %q", got, want)
			}
			if _, err := os.Stat(staged); !os.IsNotExist(err) {
				t.Fatalf("staged output should be cleaned up after checkpointing, stat error = %v", err)
			}
			c = loadTestCoordinator(t, nil, 1)
			if c.state.ID != reduce.JobID || !c.state.done() {
				t.Fatalf("completed job was not checkpointed: %+v", c.state)
			}
			requestTask(t, c, reduce.JobID, ExitTask)
		})
	}
}

func loadTestCoordinator(t *testing.T, files []string, nReduce int) *Coordinator {
	t.Helper()
	state, err := loadJob(files, nReduce)
	if err != nil {
		t.Fatal(err)
	}
	return &Coordinator{state: state}
}

func requestTask(t *testing.T, c *Coordinator, jobID string, want TaskType) RequestTaskReply {
	t.Helper()
	var reply RequestTaskReply
	if err := c.GetTask(&RequestTaskArgs{JobID: jobID}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.TaskType != want {
		t.Fatalf("task assignment = %+v, want task type %v", reply, want)
	}
	return reply
}

func testAttemptPath(task RequestTaskReply) string {
	return attemptPath(task.JobID, task.TaskType, task.TaskID, task.Attempt)
}

// Tests using the process working directory must run serially.
func useTempWorkDir(t *testing.T) {
	t.Helper()
	previous, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(previous); err != nil {
			t.Error(err)
		}
	})
}

func writeTestFile(t *testing.T, name, contents string) {
	t.Helper()
	if err := os.WriteFile(name, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
}

func readTestFile(t *testing.T, name string) string {
	t.Helper()
	contents, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return string(contents)
}
