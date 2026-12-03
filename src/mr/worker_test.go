package mr

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestMapReduceAggregatesAcrossInputs(t *testing.T) {
	useTempWorkDir(t)
	const nReduce = 4
	for mapID, input := range []string{"apple banana apple", "cherry banana apple"} {
		name := "input-" + strconv.Itoa(mapID) + ".txt"
		writeTestFile(t, name, input)
		if err := HandleMapTask(name, mapID, nReduce, testWordMap); err != nil {
			t.Fatal(err)
		}
	}

	var output strings.Builder
	for reduceID := 0; reduceID < nReduce; reduceID++ {
		if err := HandleReduceTask(reduceID, 2, testWordReduce); err != nil {
			t.Fatal(err)
		}
		output.WriteString(readTestFile(t, reduceOutput(reduceID)))
	}
	lines := strings.Split(strings.TrimSuffix(output.String(), "\n"), "\n")
	sort.Strings(lines)
	if got, want := strings.Join(lines, "\n"), "apple 3\nbanana 2\ncherry 1"; got != want {
		t.Fatalf("reduce output = %q, want %q", got, want)
	}
}

func TestWorkerReconnectsAfterCoordinatorCrash(t *testing.T) {
	dir := t.TempDir()
	probe, err := net.Listen("unix", filepath.Join(dir, "probe.sock"))
	if errors.Is(err, os.ErrPermission) {
		t.Skipf("local Unix sockets are blocked: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}

	writeTestFile(t, filepath.Join(dir, "input.txt"), "apple banana apple")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	coordinator, _ := startMapReduceProcess(t, ctx, dir, "coordinator")
	worker, workerLog := startMapReduceProcess(t, ctx, dir, "worker")
	waitForTestFile(t, ctx, filepath.Join(dir, "map-started"), func(string) bool { return true })

	// The worker already has an assignment and is blocked inside mapf.
	const retryMessage = "coordinator unavailable, retrying"
	previousRetries := strings.Count(readTestFile(t, workerLog), retryMessage)
	if err := coordinator.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.Wait(); err == nil {
		t.Fatal("killed coordinator exited successfully")
	}

	writeTestFile(t, filepath.Join(dir, "finish-map"), "")
	waitForTestFile(t, ctx, workerLog, func(log string) bool {
		return strings.Count(log, retryMessage) > previousRetries
	})

	restarted, _ := startMapReduceProcess(t, ctx, dir, "coordinator")
	if err := worker.Wait(); err != nil {
		t.Fatalf("worker failed after restart: %v", err)
	}
	if err := restarted.Wait(); err != nil {
		t.Fatalf("restarted coordinator failed: %v", err)
	}
	if got, want := readTestFile(t, filepath.Join(dir, reduceOutput(0))), "apple 2\nbanana 1\n"; got != want {
		t.Fatalf("reduce output after restart = %q, want %q", got, want)
	}
}

func TestMapReduceChildProcess(t *testing.T) {
	switch os.Getenv("MR_TEST_PROCESS") {
	case "coordinator":
		c := MakeCoordinator([]string{"input.txt"}, 1)
		for !c.Done() {
			time.Sleep(10 * time.Millisecond)
		}
	case "worker":
		Worker(func(filename, input string) []KeyValue {
			// Creating the marker exclusively also fails the test if map is rerun.
			marker, err := os.OpenFile("map-started", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				t.Fatalf("signal map start: %v", err)
			}
			if err := marker.Close(); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			waitForTestFile(t, ctx, "finish-map", func(string) bool { return true })
			return testWordMap(filename, input)
		}, testWordReduce)
	default:
		t.Skip("subprocess entry point")
	}
}

func startMapReduceProcess(t *testing.T, ctx context.Context, dir, role string) (*exec.Cmd, string) {
	t.Helper()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	logFile, err := os.CreateTemp(dir, role+"-*.log")
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	cmd := exec.CommandContext(ctx, binary, "-test.run=^TestMapReduceChildProcess$")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "MR_TEST_PROCESS="+role, "MR_COORDINATOR_SOCKET=coordinator.sock")
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", role, err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		if t.Failed() {
			output, _ := os.ReadFile(logFile.Name())
			t.Logf("%s log:\n%s", role, output)
		}
	})
	return cmd, logFile.Name()
}

func waitForTestFile(t *testing.T, ctx context.Context, path string, ready func(string) bool) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		data, err := os.ReadFile(path)
		if err == nil && ready(string(data)) {
			return
		}
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", path, ctx.Err())
		case <-ticker.C:
		}
	}
}

func testWordMap(_ string, input string) []KeyValue {
	var pairs []KeyValue
	for _, word := range strings.Fields(input) {
		pairs = append(pairs, KeyValue{Key: word, Value: "1"})
	}
	return pairs
}

func testWordReduce(_ string, values []string) string {
	return strconv.Itoa(len(values))
}
