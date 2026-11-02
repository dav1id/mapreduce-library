#include "mapreduce.h"
#include "threadpool.h"
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

/*
1. Creating a thread pool: The master thread, in a library function called MR Run, creates a thread pool that
holds T threads. These threads will be used to perform map tasks in the map phase and reduce tasks in
the reduce phase of MapReduce. By keeping a fixed number of threads in reserve, the thread pool helps
minimize the overhead of thread creation and destruction.
*/

typedef struct partition_pair {
    char* key;
    char* value;
    struct partition_pair* next;
} partition_pair;

typedef struct partition {
    pthread_mutex_t partition_mutex;
    partition_pair* head;
} partition;

static partition** partition_list;
static max_parts;

unsigned int MR_Partitioner(char* key, unsigned int num_partitions) {
    unsigned long hash = 5381;
    int c;
    while ((c = *key++) != '\0')
        hash = ((hash << 5) + hash) + c;   // hash * 33 + c
    return hash % num_partitions;
}

void MR_Emit(char* key, char* value) {
    int partition_num = MR_Partitioner(key, max_parts);
    partition* partition_selected = partition_list[partition_num];

    partition_pair* pair = malloc(sizeof(partition_pair));
    pair->next = NULL;
    pair->key = key; pair->value = value;

    partition_pair* curr = partition_selected->head;
    partition_pair* last = curr;

    // put into ascending order the (key, value) pair
    while (curr != NULL) {
        if (strcmp(key, curr->key) >= 0) {
            // Our new pair should come before the curr pair
            if (curr != partition_selected->head) {
                last->next = pair;
                pair->next = curr;

            } else {
                partition_selected->head = pair;
                pair->next = curr;
            }
        }
    }
}

void MR_Run(unsigned int file_count, char* file_names[],
            Mapper mapper, Reducer reducer,
            unsigned int num_workers, unsigned int num_parts) {

    partition_list = malloc(sizeof(partition*)*num_parts);
    max_parts = num_parts;

    partition* curr = NULL;
    int incr = 0;

    while (num_parts != incr) {
        curr = malloc(sizeof(partition));
        curr->head = NULL;

        partition_list[incr] = curr;
        incr++;
    }


    /*
        Creating a list of the stats of the files, then having the idx of the file_names next
        to them in matrix form -> sorting with (i, j)
     */

    int files_by_size[file_count][2];

    for (int i = 0; i < file_count; ++i) {
        struct stat st;
        stat(file_names[i], &st);
        const long file_size = st.st_size;

        files_by_size[i][0] = file_size; // file_size
        files_by_size[i][1] = i; // and then i
    }

    int i = 0;

    while (i != file_count) {
        int j = 0;

        while (j != file_count) {
            if (files_by_size[i][0] < files_by_size[j][0]) {
                const int temp_file_size = files_by_size[j][0];
                const int temp_file_name_idx = files_by_size[j][1];

                files_by_size[j][0] = files_by_size[i][0];
                files_by_size[j][1] = files_by_size[i][1];

                files_by_size[i][0] = temp_file_size;
                files_by_size[i][1] = temp_file_name_idx;
            }
            j++;
        }

        i++;
    }

    // Calling jobs
    ThreadPool_t* thread_pool = ThreadPool_create(num_workers);

    for (int i = 0; i < file_count; ++i)
        ThreadPool_add_job(thread_pool, (thread_func_t) mapper, file_names[files_by_size[i][1]]);

    ThreadPool_check(thread_pool);
    ThreadPool_destroy(thread_pool);
}