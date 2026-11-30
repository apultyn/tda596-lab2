package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {
	if address := os.Getenv("MR_COORD_ADDR"); address != "" {
		if err := runDistributedWorker(address, mapf, reducef); err != nil {
			log.Fatal(err)
		}
		return
	}
	var err error
	for {
		args := RequestTaskArgs{}
		reply := RequestTaskReply{}

		ok := call("Coordinator.GetTask", &args, &reply)
		if !ok {
			return
		}

		switch reply.TaskType {
		case MapTask:
			err = HandleMapTask(reply.Filename, reply.TaskID, reply.NReduce, mapf)
		case ReduceTask:
			err = HandleReduceTask(reply.TaskID, reply.NMap, reducef)
		case WaitTask:
			time.Sleep(250 * time.Millisecond)
		case ExitTask:
			return
		}

		if err != nil {
			log.Fatal(err)
		}
	}
}

func HandleMapTask(inputFileName string, taskID, nReduce int, mapf func(string, string) []KeyValue) error {
	if nReduce <= 0 {
		return fmt.Errorf("number of reduce tasks must be positive: %d", nReduce)
	}

	content, err := os.ReadFile(inputFileName)
	if err != nil {
		return fmt.Errorf("read input %q: %w", inputFileName, err)
	}

	return writeMapOutput(mapf(inputFileName, string(content)), nReduce, func(partition int) string {
		return fmt.Sprintf("mr-%d-%d", taskID, partition)
	}, func(int) {})
}

func writeMapOutput(pairs []KeyValue, nReduce int, filename func(int) string, progress func(int)) error {
	buckets := make([][]KeyValue, nReduce)
	for _, kv := range pairs {
		partition := ihash(kv.Key) % nReduce
		buckets[partition] = append(buckets[partition], kv)
	}

	for partition, bucket := range buckets {
		err := writeTaskFile(filename(partition), func(w io.Writer) error {
			encoder := json.NewEncoder(w)
			for _, kv := range bucket {
				if err := encoder.Encode(kv); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		progress(partition + 1)
	}
	return nil
}

func HandleReduceTask(taskID, nMap int, reducef func(string, []string) string) error {
	var pairs []KeyValue
	for mapID := 0; mapID < nMap; mapID++ {
		var err error
		pairs, err = readPartition(pairs, fmt.Sprintf("mr-%d-%d", mapID, taskID))
		if err != nil {
			return err
		}
	}
	return writeReduceOutput(fmt.Sprintf("mr-out-%d", taskID), pairs, reducef, func(float64) error { return nil })
}

func readPartition(pairs []KeyValue, filename string) ([]KeyValue, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	decoder := json.NewDecoder(file)
	for {
		var kv KeyValue
		err := decoder.Decode(&kv)
		if err == io.EOF {
			return pairs, nil
		}
		if err != nil {
			return nil, fmt.Errorf("decode partition %q: %w", filename, err)
		}
		pairs = append(pairs, kv)
	}
}

func writeReduceOutput(filename string, pairs []KeyValue, reducef func(string, []string) string, progress func(float64) error) error {
	sort.Slice(pairs, func(i, j int) bool {
		return pairs[i].Key < pairs[j].Key
	})
	if err := progress(0); err != nil {
		return err
	}

	return writeTaskFile(filename, func(w io.Writer) error {
		for start := 0; start < len(pairs); {
			key := pairs[start].Key
			end := start + 1
			for end < len(pairs) && pairs[end].Key == key {
				end++
			}
			values := make([]string, end-start)
			for i := start; i < end; i++ {
				values[i-start] = pairs[i].Value
			}
			if _, err := fmt.Fprintf(w, "%v %v\n", key, reducef(key, values)); err != nil {
				return err
			}
			start = end
			if err := progress(float64(start) / float64(len(pairs))); err != nil {
				return err
			}
		}
		return nil
	})
}

func writeTaskFile(filename string, write func(io.Writer) error) error {
	file, err := os.CreateTemp(filepath.Dir(filename), "mr-task-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	if err := write(file); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), filename)
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		return false
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	return false
}
