package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type TaskStatus int

const (
	TaskIdle = iota
	TaskInProgress
	TaskDone
)

type Task struct {
	fileName  string
	id        int
	startTime time.Time
	status    TaskStatus
}

type Coordinator struct {
	// Your definitions here.
	files       []string // 所有文件名
	nReduce     int      // reduce任务总数
	nMap        int      // map任务总数
	mapTasks    []Task   // 预设好的mapTask执行任务列表
	reduceTasks []Task   // 预设好的reduceTask执行任务列表

	nFinishMap    int // 已完成的map任务数量
	nFinishReduce int // 已完成的reduce任务数量
	mu            sync.Mutex
}

func (c *Coordinator) ReportTasks(argsDone *WorkerArgs, replyDone *WorkerReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch argsDone.JobType {
	case MAPTASK:
		mapId := argsDone.MapTaskId
		// 如果执行时间超过10s，Accept = false,不更新参数
		// 否则更新nFinishMap和mapTasks
		if mapId < 0 || mapId >= len(c.mapTasks) || c.mapTasks[mapId].status != TaskInProgress {
			log.Printf("ignore stale map report: mapId=%d status=%v", mapId, c.mapTasks[mapId].status)
			replyDone.Accept = false
			return nil
		}

		if time.Since(c.mapTasks[mapId].startTime) > 10*time.Second {
			log.Printf("%v task delay overceed 10 seconds", mapId)
			replyDone.Accept = false
			return nil
		}
		c.mapTasks[mapId].status = TaskDone
		c.nFinishMap++
		replyDone.Accept = true
	case REDUCETASK:
		reduceId := argsDone.ReduceTaskId
		// 如果执行时间超过10s，Accept = false,不更新参数
		// 否则更新nFinishMap和mapTasks
		if reduceId < 0 || reduceId >= len(c.reduceTasks) || c.reduceTasks[reduceId].status != TaskInProgress {
			log.Printf("ignore stale reduce report: reduceId=%d status=%v", reduceId, c.reduceTasks[reduceId].status)
			replyDone.Accept = false
			return nil
		}
		if time.Since(c.reduceTasks[reduceId].startTime) > 10*time.Second {
			log.Printf("%v task delay overceed 10 seconds", reduceId)
			replyDone.Accept = false
			return nil
		}

		c.reduceTasks[reduceId].status = TaskDone
		c.nFinishReduce++
		replyDone.Accept = true
	}
	return nil
}

// Your code here -- RPC handlers for the worker to call.
func (c *Coordinator) AllocateTasks(args *WorkerArgs, reply *WorkerReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// 分配MAP任务类型条件：
	if c.nFinishMap < c.nMap {
		// MAPTASK 1
		// 遍历mapTasks, taskstatus = 0 直接分配
		// taskstatus = 1且超时，直接分配
		// taskstatus = 2 跳过
		// 都在inprogress且没有超时要waitjob

		reply.JobType = WAITJOB // 兜底
		assigned := false       // 处理全部未超时的情况，业务逻辑更清晰

		for idx, task := range c.mapTasks {
			if task.status == TaskDone {
				continue
			}
			if task.status == TaskIdle || (task.status == TaskInProgress && time.Since(task.startTime) > 10*time.Second) {
				log.Printf("[allocate MAPTASK] mapTaskId = %v", idx)
				reply.JobType = MAPTASK
				reply.Filename = c.files[idx]
				reply.MapTaskId = idx
				reply.Nreduce = c.nReduce

				c.mapTasks[idx].status = TaskInProgress
				c.mapTasks[idx].startTime = time.Now()
				assigned = true
				break
			}
		}
		if !assigned {
			reply.JobType = WAITJOB
		}

	} else if c.nFinishMap == c.nMap && c.nFinishReduce < c.nReduce {
		// REDUCETASK 2

		// 处理逻辑和mapTask类似
		reply.JobType = WAITJOB // 兜底
		assigned := false       // 处理全部未超时的情况，业务逻辑更清晰

		for idx, task := range c.reduceTasks {
			if task.status == TaskDone {
				continue
			}
			if task.status == TaskIdle || (task.status == TaskInProgress && time.Since(task.startTime) > 10*time.Second) {
				log.Printf("[allocate REDUCETASK] reduceTaskID = %v", idx)

				reply.JobType = REDUCETASK
				reply.ReduceTaskId = idx
				reply.Nreduce = c.nReduce

				c.reduceTasks[idx].status = TaskInProgress
				c.reduceTasks[idx].startTime = time.Now()
				assigned = true
				break
			}
		}
		if !assigned {
			reply.JobType = WAITJOB
		}

	} else if c.nFinishMap == c.nMap && c.nFinishReduce == c.nReduce {
		// COMPLETEJOB 3
		reply.JobType = COMPLETEJOB

		// TODO 是否在这里增加处理所有mr-out-nreduce文件的操作
		// 但这里有个问题，main/mrcoordinate是每隔1s轮询c.Done()状态
		// 如果是在这里写最后的文件处理操作，很可能还没结束就done了
	}

	return nil
}

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return (c.nFinishMap == c.nMap) && (c.nFinishReduce == c.nReduce)
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.
	c.files = files
	c.nReduce = nReduce
	c.nMap = len(files)
	c.mapTasks = make([]Task, c.nMap)
	c.reduceTasks = make([]Task, c.nReduce)
	log.Printf("coordinate start, files = %v\n, nMap = %v, nReduce = %v", c.files, c.nMap, c.nReduce)
	// fmt.Printf("coordinate start, files = %v\n, nMap = %v, nReduce = %v", c.files, c.nMap, c.nReduce)

	c.server(sockname)
	return &c
}
