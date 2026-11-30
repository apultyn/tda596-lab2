package mr

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

const checkpointName = "job.json"

// OpenDistributedCoordinator loads or creates a job on the coordinator's disk.
func OpenDistributedCoordinator(config DistributedConfig) (*DistributedCoordinator, error) {
	if config.StateDir == "" {
		return nil, errors.New("a state directory is required")
	}
	stateDir, err := filepath.Abs(config.StateDir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(stateDir, 0700); err != nil {
		return nil, err
	}
	c := &DistributedCoordinator{
		stateDir:  stateDir,
		speculate: config.Speculate,
		lastSeen:  make(map[string]time.Time),
		progress:  make(map[uint64]progressSample),
	}

	state, err := os.ReadFile(filepath.Join(stateDir, checkpointName))
	if err == nil {
		if err := json.Unmarshal(state, &c.state); err != nil {
			return nil, fmt.Errorf("read checkpoint: %w", err)
		}
		if err := c.resume(config); err != nil {
			return nil, err
		}
		c.resumedAt = time.Now()
		return c, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if len(config.Inputs) == 0 || config.NReduce < 0 {
		return nil, errors.New("a new job requires at least one input and a positive reducer count")
	}
	if config.NReduce == 0 {
		config.NReduce = 10
	}
	if config.OutputDir == "" {
		config.OutputDir = "."
	}
	outputDir, err := filepath.Abs(config.OutputDir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(outputDir, 0755); err != nil {
		return nil, err
	}
	id, err := newSessionID()
	if err != nil {
		return nil, err
	}
	c.state = jobState{
		ID: id, OutputDir: outputDir,
		Maps: make([]distributedTask, len(config.Inputs)), Reduces: make([]distributedTask, config.NReduce),
	}
	for _, name := range config.Inputs {
		path, err := filepath.Abs(name)
		if err != nil {
			return nil, err
		}
		info, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("input %q must be a regular file", name)
		}
		c.state.Inputs = append(c.state.Inputs, jobInput{Name: name, Path: path, Size: info.Size()})
	}
	if err := c.saveLocked(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *DistributedCoordinator) resume(config DistributedConfig) error {
	if !validSessionID(c.state.ID) || c.state.OutputDir == "" || len(c.state.Reduces) == 0 || len(c.state.Inputs) != len(c.state.Maps) {
		return errors.New("invalid job checkpoint")
	}
	if config.OutputDir != "" {
		path, err := filepath.Abs(config.OutputDir)
		if err != nil {
			return err
		}
		if path != c.state.OutputDir {
			return errors.New("output directory differs from the saved job")
		}
	}
	if config.NReduce != 0 && config.NReduce != len(c.state.Reduces) {
		return errors.New("reducer count differs from the saved job")
	}
	if len(config.Inputs) != 0 {
		if len(config.Inputs) != len(c.state.Inputs) {
			return errors.New("input list differs from the saved job")
		}
		for i, name := range config.Inputs {
			path, err := filepath.Abs(name)
			if err != nil {
				return err
			}
			if path != c.state.Inputs[i].Path || name != c.state.Inputs[i].Name {
				return errors.New("input list differs from the saved job")
			}
		}
	}
	for id, task := range c.state.Reduces {
		if task.Reduce != nil && !task.Reduce.Published {
			if err := c.publishLocked(id); err != nil {
				return fmt.Errorf("resume reduce %d: %w", id, err)
			}
		}
	}
	return nil
}

// Any checkpoint error stops state changes until restart. A failed directory
// sync can leave either the old or the new checkpoint on disk.
func (c *DistributedCoordinator) saveLocked() error {
	err := c.writeCheckpoint()
	if err != nil {
		c.failed = fmt.Errorf("save job checkpoint: %w", err)
	}
	return c.failed
}

func (c *DistributedCoordinator) writeCheckpoint() error {
	stage, err := os.CreateTemp(c.stateDir, ".job-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(stage.Name())
	defer stage.Close()

	if err := json.NewEncoder(stage).Encode(c.state); err != nil {
		return err
	}
	if err := stage.Sync(); err != nil {
		return err
	}
	if err := stage.Close(); err != nil {
		return err
	}
	if err := os.Rename(stage.Name(), filepath.Join(c.stateDir, checkpointName)); err != nil {
		return err
	}
	return syncDirectory(c.stateDir)
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func attemptQuery(ref attemptRef) url.Values {
	return url.Values{
		"job": {ref.Job}, "worker": {ref.Worker},
		"task": {strconv.Itoa(ref.Task)}, "attempt": {strconv.FormatUint(ref.Attempt, 10)},
	}
}

func readAttemptQuery(values url.Values, kind TaskType) (attemptRef, error) {
	task, taskErr := strconv.Atoi(values.Get("task"))
	attempt, attemptErr := strconv.ParseUint(values.Get("attempt"), 10, 64)
	job, worker := values.Get("job"), values.Get("worker")
	if taskErr != nil || task < 0 || attemptErr != nil || attempt == 0 || !validSessionID(job) || !validSessionID(worker) {
		return attemptRef{}, errors.New("invalid attempt")
	}
	return attemptRef{Job: job, Worker: worker, Kind: kind, Task: task, Attempt: attempt}, nil
}

func (c *DistributedCoordinator) receiveOutput(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	ref, err := readAttemptQuery(r.URL.Query(), ReduceTask)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	c.mu.Lock()
	status := c.uploadStatus(ref)
	c.mu.Unlock()
	if status != 0 {
		w.WriteHeader(status)
		return
	}

	stage, err := os.CreateTemp(c.state.OutputDir, ".mr-output-*.tmp")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	keepStage := false
	defer func() {
		stage.Close()
		if !keepStage {
			os.Remove(stage.Name())
		}
	}()

	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(stage, hash), r.Body)
	if err != nil || (r.ContentLength >= 0 && size != r.ContentLength) {
		http.Error(w, "incomplete reduce upload", http.StatusBadRequest)
		return
	}
	if err := stage.Sync(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if err := stage.Close(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if err := syncDirectory(c.state.OutputDir); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if status := c.uploadStatus(ref); status != 0 {
		w.WriteHeader(status)
		return
	}
	task := c.task(ref)
	task.Duration = time.Since(task.attempt(ref).Started)
	task.Reduce = &reduceCommit{
		Attempt: ref.Attempt, Worker: ref.Worker, Stage: filepath.Base(stage.Name()),
		Digest: hex.EncodeToString(hash.Sum(nil)),
	}
	c.clearAttempts(task)
	keepStage = true
	if err := c.saveLocked(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if err := c.publishLocked(ref.Task); err != nil {
		c.failed = err
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	log.Printf("committed reduce task=%d attempt=%d worker=%s", ref.Task, ref.Attempt, ref.Worker)
	w.WriteHeader(http.StatusNoContent)
}

// A zero status allows the upload to proceed.
func (c *DistributedCoordinator) uploadStatus(ref attemptRef) int {
	if c.failed != nil {
		return http.StatusInternalServerError
	}
	task := c.task(ref)
	if task != nil && task.Reduce != nil && task.Reduce.Published &&
		task.Reduce.Attempt == ref.Attempt && task.Reduce.Worker == ref.Worker {
		return http.StatusNoContent
	}
	a := task.attempt(ref)
	if a == nil || !a.PausedAt.IsZero() {
		return http.StatusConflict
	}
	return 0
}

func (c *DistributedCoordinator) publishLocked(id int) error {
	commit := c.state.Reduces[id].Reduce
	output := filepath.Join(c.state.OutputDir, fmt.Sprintf("mr-out-%d", id))
	stage := filepath.Join(c.state.OutputDir, commit.Stage)
	if err := os.Rename(stage, output); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		// The coordinator may have crashed after renaming but before acknowledging.
		if err := verifyDigest(output, commit.Digest); err != nil {
			return err
		}
	}
	if err := syncDirectory(c.state.OutputDir); err != nil {
		return err
	}
	commit.Published = true
	return c.saveLocked()
}

func verifyDigest(path, expected string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return err
	}
	if hex.EncodeToString(digest.Sum(nil)) != expected {
		return fmt.Errorf("reduce output %q does not match the saved commit", path)
	}
	return nil
}
