package mr

import (
	"sort"
	"time"
)

func (c *DistributedCoordinator) straggler(now time.Time, mapsReady bool) (TaskType, int, bool) {
	for _, kind := range []TaskType{MapTask, ReduceTask} {
		for _, task := range c.tasks(kind) {
			for _, a := range task.Attempts {
				if a.Speculative && a.PausedAt.IsZero() && c.live(a, now) {
					return WaitTask, 0, false
				}
			}
		}
	}

	kind := MapTask
	if mapsReady {
		kind = ReduceTask
	}
	var longest time.Duration
	best := -1
	for id, task := range c.tasks(kind) {
		if len(task.Attempts) != 1 {
			continue
		}
		a := task.Attempts[0]
		report, ok := c.progress[a.ID]
		if !ok || !a.PausedAt.IsZero() || !now.Before(a.Deadline) || now.Sub(report.At) > 3*reportInterval {
			continue
		}
		elapsed := now.Sub(a.Started)
		typical := c.typicalDuration(kind, id)
		if typical == 0 || elapsed < 2*time.Second || elapsed < 3*typical {
			continue
		}
		// The Map callback is opaque, as is a Reduce callback for one key.
		// Use elapsed time as a conservative fallback until measurable work resumes.
		remaining := elapsed
		if report.Fraction > 0 && report.Stage != "map" {
			remaining = time.Duration(float64(elapsed) * (1 - report.Fraction) / report.Fraction)
		}
		if remaining > typical && remaining > longest && now.Add(typical).Before(a.Deadline) {
			longest, best = remaining, id
		}
	}
	return kind, best, best >= 0
}

func (c *DistributedCoordinator) typicalDuration(kind TaskType, id int) time.Duration {
	var samples []time.Duration
	for i, task := range c.tasks(kind) {
		if task.Duration <= 0 {
			continue
		}
		if kind == MapTask {
			size, sampleSize := c.state.Inputs[id].Size, c.state.Inputs[i].Size
			if size/2 > sampleSize || sampleSize/2 > size {
				continue
			}
		}
		samples = append(samples, task.Duration)
	}
	if len(samples) < 2 {
		return 0
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	return samples[len(samples)/2]
}
