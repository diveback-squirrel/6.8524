package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type WorkerArgs struct {
	JobType int // 0 map task 1 reduce task
	MapTaskId int 
	ReduceTaskId int
}

type WorkerReply struct {
	JobType int // 0 map task 1 reduce task
	Filename string // 文件名
	Nreduce int // 开启多少个reduce任务
	MapTaskId int //记录当前对应map任务编号，标识文件，避免并发写入文件造成混乱
	ReduceTaskId int // 记录reduce任务编号

	Accept bool // 是否接受任务结果
}

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

