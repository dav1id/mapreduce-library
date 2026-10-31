#include "mapreduce.h"
#include "threadpool.h"

/*
1. Creating a thread pool: The master thread, in a library function called MR Run, creates a thread pool that
holds T threads. These threads will be used to perform map tasks in the map phase and reduce tasks in
the reduce phase of MapReduce. By keeping a fixed number of threads in reserve, the thread pool helps
minimize the overhead of thread creation and destruction.
*/


void MR_Run(unsigned int file_count, char* file_names[],
            Mapper mapper, Reducer reducer,
            unsigned int num_workers, unsigned int num_parts) {
    
    ThreadPool_t* thread_pool = ThreadPool_create(num_workers);
}

