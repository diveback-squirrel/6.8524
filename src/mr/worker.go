package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// for sorting by key.
type ByKey []KeyValue

// for sorting by key.
func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

const (
	MAPTASK     = 0
	REDUCETASK  = 1
	WAITJOB     = 2
	COMPLETEJOB = 3
)

// use ihash(key) % ReduceTaskIdReduceTaskId to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string,
) {
	coordSockName = sockname

	// Your worker implementation here.
	// 在循环中ask coordinator for a task
	// read task input from one or more files
	// 执行task
	// 将task output写出到文件中
	// 获取新任务
	for {
		args := WorkerArgs{}
		reply := WorkerReply{}
		ok := call("Coordinator.AllocateTasks", &args, &reply)
		if !ok {
			fmt.Printf("call rpc failed")
			return // Ò
		}

		switch reply.JobType {
		case MAPTASK:
			// do something
			filename := reply.Filename
			nreduce := reply.Nreduce
			taskId := reply.MapTaskId
			content, err := os.ReadFile(filename)
			log.Printf("worker %v id doing [MAPTASK] %v", os.Getpid(), taskId)
			if err != nil {
				log.Fatalf("cannot read content, %v", err)
			}
			kva := mapf(filename, string(content))

			// 需要将对应的ihash(s)分配到对应ReduceTaskId的bucket内存中，不然每次遍历都需要重新创建文件
			kva_allo := make([][]KeyValue, nreduce)
			for i := range kva_allo {
				kva_allo[i] = make([]KeyValue, 0)
			}

			// 创建“mr-x-y.txt”文件，写入mapf中间值
			for _, val := range kva {
				index := ihash(val.Key) % nreduce
				kva_allo[index] = append(kva_allo[index], val)
			}

			tmpOutFiles := make([]string, len(kva_allo)) // 保存临时文件名列表，后续用os.rename替换
			for id := range kva_allo {
				// tmpOutFile := fmt.Sprintf("mr-%v-%v", taskId, id)
				tmpOutFile := fmt.Sprintf("mr-%v-%v-%s", taskId, id, RandString(10))
				tmpOutFiles[id] = tmpOutFile

				file, err := os.Create(tmpOutFile)
				if err != nil {
					log.Fatalf("cannot create %v: %v", tmpOutFile, err)
				}
				enc := json.NewEncoder(file)
				for _, keyval := range kva_allo[id] {
					err := enc.Encode(&keyval)
					if err != nil {
						log.Fatalf("cannot encode json: %v", err)
					}
				}
				file.Close()
			}

			// 告知coordinate任务完成
			argsDone := WorkerArgs{JobType: MAPTASK, MapTaskId: reply.MapTaskId}
			replyDone := WorkerReply{}
			ok := call("Coordinator.ReportTasks", &argsDone, &replyDone)
			if !ok {
				fmt.Printf("call maptask report failed")
				return // Ò
			}

			if !replyDone.Accept {
				for _, outFile := range tmpOutFiles {
					_ = os.Remove(outFile)
				}
				continue
			}

			// 临时文件转为正式文件
			for idx, outFile := range tmpOutFiles {
				err := os.Rename(outFile, fmt.Sprintf("mr-%v-%v", taskId, idx))
				if err != nil {
					log.Printf("[maptask] os rename failed")
				}
				_ = os.Remove(outFile)
			}
			time.Sleep(1 * time.Second)

		case REDUCETASK:
			// do
			// 对于‘mr-{maptaskid}-{ReduceTaskId}.txt文件’，根据传入的ReduceTaskId，读取所有相同ReduceTaskId的文件【前置条件是所有map任务做完？】
			// 将对应的内容（w 1\n w 1）整合成 w w []string的形式，调用reducef函数
			// 将结果写入mr-{ReduceTaskId}.txt文件，因为前置map任务已经完成，所以这里确认只写入一次到对应的txt文件
			ReduceTaskId := reply.ReduceTaskId
			log.Printf("worker %v id doing [REDUCETASK] %v", os.Getpid(), ReduceTaskId)

			pattern := fmt.Sprintf("mr-*-%v", ReduceTaskId)
			files, err := filepath.Glob(pattern)
			if err != nil {
				log.Fatalf("[REDUCETASK] read files fail, %v", err)
			}
			kva := []KeyValue{}
			for _, file := range files {
				f, err := os.Open(file)
				if err != nil {
					log.Fatalf("[REDUCETASK] read single file %v fail, %v", file, err)
				}
				dec := json.NewDecoder(f)
				for {
					var kv KeyValue
					if err := dec.Decode(&kv); err != nil {
						break
					}
					kva = append(kva, kv)
				}
				f.Close()
			}

			// mr-*-ReduceTaskId文件为乱序，需要按照KEYVALUE形式排序
			// word 1
			// cat 1
			// word 1
			// ooo 1
			// ...
			sort.Sort(ByKey(kva))

			tmpOutFile := fmt.Sprintf("mr-out-%v-%v", ReduceTaskId, RandString(10))
			ofile, err := os.Create(tmpOutFile)
			if err != nil {
				log.Printf("cannot create %v: %v", tmpOutFile, err)
			}

			i := 0
			for i < len(kva) {
				j := i + 1
				for j < len(kva) && kva[j].Key == kva[i].Key {
					j++
				}
				values := []string{}
				for k := i; k < j; k++ {
					values = append(values, kva[k].Value)
				}
				output := reducef(kva[i].Key, values)

				// 因为已经排好序了，可以直接写入文件，不需要存入一个内存map中
				fmt.Fprintf(ofile, "%v %v\n", kva[i].Key, output)

				i = j
			}
			ofile.Close()

			// 告知coordinate任务完成
			argsDone := WorkerArgs{JobType: REDUCETASK, ReduceTaskId: reply.ReduceTaskId}
			replyDone := WorkerReply{}
			ok := call("Coordinator.ReportTasks", &argsDone, &replyDone)
			if !ok {
				fmt.Printf("call reduceTask report failed")
				return // Ò
			}

			if !replyDone.Accept {
				_ = os.Remove(tmpOutFile)
				continue
			}

			// 临时文件修改为正式文件
			outFile := fmt.Sprintf("mr-out-%v", ReduceTaskId)
			os.Rename(tmpOutFile, outFile)
			os.Remove(tmpOutFile)
			time.Sleep(1 * time.Second)

		case WAITJOB:
			time.Sleep(1 * time.Second)
		case COMPLETEJOB:
			return
		default:
			panic(fmt.Sprintf("unexpected job type: %v", reply.JobType))
		}
	}

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()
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
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}
