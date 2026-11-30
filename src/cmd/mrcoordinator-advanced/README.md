# Advanced MapReduce

Build from `src` using the same Go toolchain and build flags for the worker and plugin.

```bash
go build -o /tmp/mr-coordinator ./cmd/mrcoordinator-advanced
go build -o /tmp/mr-worker ./main/mrworker.go
go build -buildmode=plugin -o /tmp/wc.so ./mrapps/wc.go
```

Start the coordinator from `src`. Use a separate state directory and output directory for each job.

```bash
/tmp/mr-coordinator -state-dir mr-state -output-dir mr-output main/pg-*.txt
```

In separate terminals, start workers. Each worker creates a private directory on its local disk. Set `MR_WORK_DIR` to choose the parent directory.

```bash
MR_COORD_ADDR=127.0.0.1:1234 /tmp/mr-worker /tmp/wc.so
```

To run across machines, bind the coordinator with `-addr 0.0.0.0:1234` and set `MR_COORD_ADDR` to its private address and port. On each worker set `MR_WORKER_LISTEN=0.0.0.0:4321` and `MR_WORKER_ADVERTISE` to that worker's private address and port. Workers fetch input from the coordinator and intermediate partitions from one another over HTTP. Keep the input files on the coordinator until the job finishes.

To resume after stopping the coordinator, start it on the same address with the same `-state-dir`. It loads the inputs, reducer count, and output directory from the checkpoint. When the coordinator logs completion, all `mr-out-*` files are published. It continues serving completion replies so reconnecting workers can exit. Stop it after the workers have exited.

## Tests

From `src` run the advanced tests and the supplied basic suite.

```bash
go test -race ./mr ./cmd/mrcoordinator-advanced
(cd main && RACE=-race bash test-mr.sh)
```

For a straggler comparison, run the same inputs and the same delayed worker twice with separate state and output directories. Pass `-speculate=false` for the timeout baseline. Compare the time to the coordinator's completion message and count assignments logged with `speculative=true`.
