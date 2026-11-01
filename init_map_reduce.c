#include "mapreduce.h"
#include "threadpool.h"
#include <stdlib.h>

/*
1. Creating a thread pool: The master thread, in a library function called MR Run, creates a thread pool that
holds T threads. These threads will be used to perform map tasks in the map phase and reduce tasks in
the reduce phase of MapReduce. By keeping a fixed number of threads in reserve, the thread pool helps
minimize the overhead of thread creation and destruction.
*/

typedef struct partition_pair {
    char* key;
    char* value;
} partition_pair;

typedef struct partition {
    pthread_mutex_t partition_mutex;
    partition_pair* head;

} partition;

static partition** partition_list;
static max_parts;

unsigned int MR_Partitioner(char* key, unsigned int num_partitions) {

}

void MR_Emit(char* key, char* value) {
    int partition_num = MR_Partitioner(key, max_parts);
    partition** partition_selected = partition_list[partition_num];

}

void MR_Run(unsigned int file_count, char* file_names[],
            Mapper mapper, Reducer reducer,
            unsigned int num_workers, unsigned int num_parts) {

    partition_list = malloc(sizeof(partition)*num_parts);
    max_parts = num_parts;

    partition* curr = NULL;
    int incr = 0;

    while (num_parts != incr) {
        curr = malloc(sizeof(partition));
        curr->head == NULL;

        partition_list[incr] = curr;
        incr++;
    }

    ThreadPool_job_queue_t* job_queue = malloc(sizeof(ThreadPool_job_queue_t));

    // TODO: sort file_names by file size (stat), smallest first
    ThreadPool_t* thread_pool = ThreadPool_create(num_workers);

    for (int i = 0; i < file_count; ++i) {
        ThreadPool_job_t* threadPool_job = malloc(sizeof(ThreadPool_job_t));
        ThreadPool_add_job(thread_pool, (thread_func_t) mapper, file_names[i]);
    }

    ThreadPool_check(thread_pool); // waiting for the mapping to finish
}

