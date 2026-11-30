package mr

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func testDistributedJob(t *testing.T, maps, reduces int, speculate bool) (*DistributedCoordinator, DistributedConfig) {
	t.Helper()
	path := t.TempDir()
	config := DistributedConfig{
		StateDir: filepath.Join(path, "state"), OutputDir: filepath.Join(path, "output"),
		NReduce: reduces, Speculate: speculate,
	}
	for i := 0; i < maps; i++ {
		input := filepath.Join(path, fmt.Sprintf("input-%d", i))
		if err := os.WriteFile(input, []byte("apple banana\n"), 0600); err != nil {
			t.Fatal(err)
		}
		config.Inputs = append(config.Inputs, input)
	}
	c, err := OpenDistributedCoordinator(config)
	if err != nil {
		t.Fatal(err)
	}
	return c, config
}

func pollTask(t *testing.T, c *DistributedCoordinator, id int, now time.Time) assignment {
	t.Helper()
	task, err := c.assign(taskPoll{Job: c.state.ID, Worker: fmt.Sprintf("%032x", id)}, now)
	if err != nil {
		t.Fatal(err)
	}
	return task
}

func reportMap(t *testing.T, c *DistributedCoordinator, task assignment, now time.Time) bool {
	t.Helper()
	accepted, err := c.report(attemptReport{attemptRef: task.attemptRef, Address: "127.0.0.1:1234", Outcome: "map"}, now)
	if err != nil {
		t.Fatal(err)
	}
	return accepted
}

func putOutput(c *DistributedCoordinator, task assignment, content string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPut, "/output?"+attemptQuery(task.attemptRef).Encode(), strings.NewReader(content))
	result := httptest.NewRecorder()
	c.Handler().ServeHTTP(result, request)
	return result
}

func TestDistributedRetryAndRestart(t *testing.T) {
	c, config := testDistributedJob(t, 2, 1, false)
	start := time.Now()

	completed := pollTask(t, c, 1, start)
	if retry := pollTask(t, c, 1, start); retry.Attempt != completed.Attempt {
		t.Fatal("retrying a task poll issued a second attempt")
	}
	if !reportMap(t, c, completed, start.Add(time.Second)) {
		t.Fatal("initial map result was rejected")
	}
	running := pollTask(t, c, 2, start)

	config.Inputs = nil
	c, err := OpenDistributedCoordinator(config)
	if err != nil {
		t.Fatal(err)
	}
	if !reportMap(t, c, completed, start.Add(time.Second)) || !reportMap(t, c, running, start.Add(time.Second)) {
		t.Fatal("restart rejected a committed or active result")
	}
	reduce := pollTask(t, c, 2, start.Add(2*time.Second))
	if reduce.Kind != ReduceTask {
		t.Fatalf("want reduce after restart, got %+v", reduce)
	}
	if early := pollTask(t, c, 3, start.Add(11*time.Second)); early.Kind != WaitTask {
		t.Fatal("reduce was replaced before its 10-second deadline")
	}
	replacement := pollTask(t, c, 3, start.Add(12*time.Second))
	if replacement.Kind != ReduceTask || replacement.Task != reduce.Task || replacement.Attempt == reduce.Attempt {
		t.Fatalf("expired reduce was not replaced: %+v", replacement)
	}
	if status := putOutput(c, reduce, "stale\n").Code; status != http.StatusConflict {
		t.Fatalf("stale upload status = %d", status)
	}
	for _, data := range []string{"apple 2\n", "duplicate must not overwrite\n"} {
		if status := putOutput(c, replacement, data).Code; status != http.StatusNoContent {
			t.Fatalf("winning upload status = %d", status)
		}
	}
	output, err := os.ReadFile(filepath.Join(config.OutputDir, "mr-out-0"))
	if err != nil || string(output) != "apple 2\n" {
		t.Fatalf("unexpected output %q, err=%v", output, err)
	}
	if terminal := pollTask(t, c, 3, start.Add(13*time.Second)); terminal.Kind != ExitTask {
		t.Fatalf("want terminal reply, got %+v", terminal)
	}
}

func TestDistributedLostMapAndPausedReduce(t *testing.T) {
	c, _ := testDistributedJob(t, 2, 2, false)
	now := time.Now()
	lost := pollTask(t, c, 1, now)
	retained := pollTask(t, c, 2, now)
	reportMap(t, c, lost, now)
	reportMap(t, c, retained, now)
	finished := pollTask(t, c, 2, now)
	commitTestReduce(t, c, finished)
	reduce := pollTask(t, c, 2, now)
	lookup := locationRequest{attemptRef: reduce.attemptRef, Map: lost.Task, Observed: lost.Attempt}
	location, err := c.locate(lookup)
	if err != nil || !location.Active || location.Location != nil {
		t.Fatalf("lost map lookup = %+v, %v", location, err)
	}
	if ok, err := c.report(attemptReport{attemptRef: reduce.attemptRef, Outcome: "pause"}, now); !ok || err != nil {
		t.Fatalf("pause accepted=%t, err=%v", ok, err)
	}
	repair := pollTask(t, c, 2, now)
	if repair.Kind != MapTask || repair.Task != lost.Task || repair.Attempt == lost.Attempt {
		t.Fatalf("expected same worker to repair only the lost map, got %+v", repair)
	}
	if !reportMap(t, c, repair, now) || reportMap(t, c, lost, now) {
		t.Fatal("coordinator accepted the wrong map attempt")
	}
	resumed := pollTask(t, c, 2, now)
	if resumed.Attempt != reduce.Attempt || resumed.Partitions[lost.Task].Attempt != repair.Attempt ||
		resumed.Partitions[retained.Task].Attempt != retained.Attempt {
		t.Fatalf("incorrect resumed assignment: %+v", resumed)
	}
	location, err = c.locate(lookup)
	if err != nil || location.Location == nil || location.Location.Attempt != repair.Attempt {
		t.Fatalf("stale loss report invalidated the replacement: %+v, %v", location, err)
	}
	commitTestReduce(t, c, resumed)
	if !c.Done() {
		t.Fatal("job failed to finish after repairing the missing map")
	}
}

func commitTestReduce(t *testing.T, c *DistributedCoordinator, task assignment) {
	t.Helper()
	if task.Kind != ReduceTask {
		t.Fatalf("expected reduce, got %+v", task)
	}
	if result := putOutput(c, task, "apple 2\n"); result.Code != http.StatusNoContent {
		t.Fatalf("commit reduce returned %d: %s", result.Code, result.Body)
	}
}

func TestDistributedResumeInterruptedPublication(t *testing.T) {
	for _, renamed := range []bool{false, true} {
		t.Run(fmt.Sprintf("renamed=%t", renamed), func(t *testing.T) {
			c, config := testDistributedJob(t, 1, 1, false)
			now := time.Now()
			reportMap(t, c, pollTask(t, c, 1, now), now)
			task := pollTask(t, c, 1, now)
			output := filepath.Join(config.OutputDir, "mr-out-0")
			// A directory at the destination forces publication to stop after
			// persisting the commit intent, leaving the verified staged bytes.
			if err := os.Mkdir(output, 0700); err != nil {
				t.Fatal(err)
			}
			if status := putOutput(c, task, "apple 1\n").Code; status != http.StatusInternalServerError {
				t.Fatalf("publication status = %d", status)
			}
			if err := os.Remove(output); err != nil {
				t.Fatal(err)
			}
			if renamed {
				stage := filepath.Join(config.OutputDir, c.state.Reduces[0].Reduce.Stage)
				if err := os.Rename(stage, output); err != nil {
					t.Fatal(err)
				}
			}
			c, err := OpenDistributedCoordinator(config)
			if err != nil {
				t.Fatal(err)
			}
			if !c.Done() || putOutput(c, task, "late retry\n").Code != http.StatusNoContent {
				t.Fatal("coordinator did not recover and acknowledge the winning commit")
			}
			content, err := os.ReadFile(output)
			if err != nil || string(content) != "apple 1\n" {
				t.Fatalf("unexpected recovered output %q, err=%v", content, err)
			}
		})
	}
}

func TestDistributedSpeculationRequiresSlowProgress(t *testing.T) {
	c, _ := testDistributedJob(t, 3, 1, true)
	start := time.Now()
	slow := pollTask(t, c, 1, start)
	for i := 2; i < 4; i++ {
		reportMap(t, c, pollTask(t, c, i, start), start.Add(250*time.Millisecond))
	}
	now := start.Add(3 * time.Second)
	report := attemptReport{attemptRef: slow.attemptRef, Stage: "partition", Progress: 0.97}
	if ok, err := c.report(report, now); err != nil || !ok {
		t.Fatalf("healthy progress accepted=%t, err=%v", ok, err)
	}
	if task := pollTask(t, c, 2, now); task.Kind != WaitTask {
		t.Fatal("a nearly finished task was speculated")
	}
	report.Stage, report.Progress = "map", 0.1
	if ok, err := c.report(report, now); err != nil || !ok {
		t.Fatalf("slow progress accepted=%t, err=%v", ok, err)
	}
	backup := pollTask(t, c, 2, now)
	if backup.Kind != MapTask || backup.Task != slow.Task || backup.Attempt == slow.Attempt {
		t.Fatalf("expected backup before the timeout, got %+v", backup)
	}
	if task := pollTask(t, c, 3, now); task.Kind != WaitTask {
		t.Fatal("scheduled a second backup")
	}
	if !reportMap(t, c, backup, now) || reportMap(t, c, slow, now) {
		t.Fatal("a losing speculative attempt changed the winning map")
	}
}

func TestDistributedShuffleOverTCP(t *testing.T) {
	for _, afterFetch := range []bool{false, true} {
		t.Run(fmt.Sprintf("afterFetch=%t", afterFetch), func(t *testing.T) {
			nReduce := 2
			if afterFetch {
				nReduce = 1
			}
			c, config := testDistributedJob(t, 2, nReduce, false)
			server := httptest.NewServer(c.Handler())
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			fetched := make(chan struct{})
			unblock := make(chan struct{})
			source, sourceServer := newTestWorker(t, server)
			defer sourceServer.Close()
			worker, workerServer := newTestWorker(t, server)
			defer workerServer.Close()
			if afterFetch {
				var once sync.Once
				worker.reducef = func(key string, values []string) string {
					once.Do(func() {
						close(fetched)
						select {
						case <-unblock:
						case <-ctx.Done():
						}
					})
					return strconv.Itoa(len(values))
				}
			}

			for _, mapper := range []*distributedWorker{source, worker} {
				task, err := c.assign(taskPoll{Worker: mapper.id}, time.Now())
				if err != nil || task.Kind != MapTask {
					t.Fatalf("map assignment=%+v, err=%v", task, err)
				}
				if err := mapper.mapTask(ctx, task, &attemptProgress{}); err != nil {
					t.Fatal(err)
				}
			}

			if !afterFetch {
				// Let one reducer fetch and commit before the source goes away.
				task, err := c.assign(taskPoll{Worker: worker.id}, time.Now())
				if err != nil || task.Kind != ReduceTask {
					t.Fatalf("reduce assignment=%+v, err=%v", task, err)
				}
				if err := worker.reduceTask(ctx, task, &attemptProgress{}); err != nil {
					t.Fatal(err)
				}
				sourceServer.Close()
			}

			done := make(chan error, 1)
			go func() { done <- worker.run(ctx) }()
			if afterFetch {
				select {
				case <-fetched:
				case err := <-done:
					t.Fatalf("worker stopped before shuffle: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				sourceServer.Close()
				close(unblock)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			var matches []string
			for i := 0; i < nReduce; i++ {
				content, err := os.ReadFile(filepath.Join(config.OutputDir, fmt.Sprintf("mr-out-%d", i)))
				if err != nil {
					t.Fatal(err)
				}
				matches = append(matches, strings.Fields(string(content))...)
			}
			want := []string{"2", "2", "apple", "banana"}
			sort.Strings(matches)
			if fmt.Sprint(matches) != fmt.Sprint(want) {
				t.Fatalf("bad distributed output: %v", matches)
			}
			wantAttempts := uint64(5)
			if afterFetch {
				wantAttempts = 3
			}
			c.mu.Lock()
			attempts := c.state.NextAttempt
			c.mu.Unlock()
			if attempts != wantAttempts {
				t.Fatalf("got %d attempts, want %d", attempts, wantAttempts)
			}
		})
	}
}

func newTestWorker(t *testing.T, coordinator *httptest.Server) (*distributedWorker, *httptest.Server) {
	t.Helper()
	id, err := newSessionID()
	if err != nil {
		t.Fatal(err)
	}
	worker := &distributedWorker{
		id: id, dir: t.TempDir(), coordinator: coordinator.Listener.Addr().String(), client: coordinator.Client(),
		mapf: func(_ string, data string) []KeyValue {
			var pairs []KeyValue
			for _, word := range strings.Fields(data) {
				pairs = append(pairs, KeyValue{Key: word, Value: "1"})
			}
			return pairs
		},
		reducef: func(_ string, values []string) string { return strconv.Itoa(len(values)) },
	}
	server := httptest.NewServer(http.HandlerFunc(worker.servePartition))
	worker.address = server.Listener.Addr().String()
	return worker, server
}
