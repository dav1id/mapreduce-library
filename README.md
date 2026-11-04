# - - - - - - - - - - - - - - - - - - - - - - - - - - - - -
# Name : David Ola
# SID : 1811947
# CCID : doola
# - - - - - - - - - - - - -- - - - - - - - - - - - - - - -

Both the implementations of threadpool and mapreduce
used synchronization and mutex locks for them to function

`lock_mutex:` This mutex was used to avoid race conditions inside the threadpool when threads
wanted to run a job from the job queue. This also stopped the main-thread from clashing with any
worker threads when ThreadPool_destroy and ThreadPool_check were called 

`thread_pool_filled:` This is one of the conditions used by the worker threads. Worker threads
busy-wait until there is a job ready for them to take in the job queue

`no_threads_running:` This condition allowed the ThreadPool_check to busy wait until there were no
more threads running any job. This condition was signalled by keeping track of a counter (that is under a 
mutex lock), that threads increment and decrement when they're running/finishing a job.

`partition_mutex:` This was a condition that was apart every partition. This made it so that
worker threads wouldn't enter into a race condition when interacting with a partition.


`Partition Structure:` Each partition was its own struct, and contained the head of a linked list of a structure
that contains the (key, value) pairs (partition_pair). A partition that was created
was added to the partition_list array. Each partition contained its own mutex to avoid 
race conditions, with other threads trying to access its contents at the same time

The MR_Emit() function sorts the (key, value) pairs in ascending order when a new pair 
is added. It also updates a separate array that is used to sort the partitions when a partition
grows in size. The MR_GetNext() goes through the linked list to find the next partition_pair that
has values that match the parameters it received.

Assignment 2 was tested by using the test cases in the testcase folder. The
number of threads and parts were increased and decreased to see how the program
handles edge-case scenarios.


Table showing the difference in runtime as the threads increased.

| Threads | real (s) | user (s) | sys (s) |
|--------:|---------:|---------:|--------:|
| 2       | 8.366    | 9.422    | 0.085   |
| 5       | 1.761    | 0.001    | 0.003   |
| 20      | 3.610    | 9.608    | 0.189   |
| 40      | 3.489    | 9.425    | 0.175   |
| 60      | 3.518    | 9.484    | 0.176   |


The reduction in running time becomes limited, because there are enough threads
to cover all the available jobs, and the rest of the threads sit idle. For three jobs
with three worker threads, the addition of two more worker threads won't add anything to
the efficiency, as threads are already doing all the available jobs.