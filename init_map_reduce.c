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

pthread_mutex_t all_partition_mutex;
pthread_cond_t mapper_using_mutex;

typedef struct partition_pair {
    char* key;
    char* value;
    struct partition_pair* next;
} partition_pair;

typedef struct partition {
    pthread_mutex_t partition_mutex;
    partition_pair* head;
    int size;
} partition;

static partition** partition_list;
static int (*partition_array)[2];

static int max_parts;
static Reducer partition_reducer;

unsigned int MR_Partitioner(char* key, unsigned int num_partitions) {
    unsigned long hash = 5381;
    int c;
    while ((c = *key++) != '\0')
        hash = ((hash << 5) + hash) + c;   // hash * 33 + c
    return hash % num_partitions;
}

void MR_Emit(char* key, char* value) {
    const int partition_num = MR_Partitioner(key, max_parts);
    partition* partition_selected = partition_list[partition_num];

    pthread_mutex_lock(&partition_selected->partition_mutex);

    partition_selected->size += 1;
    partition_array[partition_num][0] = partition_selected->size; // updating the size, necessary for sjf

    partition_pair* pair = malloc(sizeof(partition_pair));
    pair->next = NULL;
    pair->key = strdup(key); pair->value = strdup(value); //confirm if stdup is needed here

    partition_pair* curr = partition_selected->head;
    partition_pair* last = NULL;

    // put into ascending order the (key, value) pair
    while (curr != NULL) {
        if (strcmp(key, curr->key) < 0)
            break;
            // Our new pair should come before the curr pair
            /*
            if (curr != partition_selected->head) {
                last->next = pair;
                pair->next = curr;

            } else {
                partition_selected->head = pair;
                pair->next = curr;
            }
            */
        last = curr;
        curr = curr->next;
    }

    if (last == NULL) {
        pair->next = partition_selected->head;
        partition_selected->head = pair;
    } else {
        pair->next = curr;
        last->next = pair;
    }

    pthread_mutex_unlock(&partition_selected->partition_mutex);
}

void MR_Reduce(void* threadarg) {
    int partition_idx = ((int*) threadarg)[1];
    const partition* partition = partition_list[partition_idx];

    int capacity = 40;
    char** keys_selected = malloc(capacity * sizeof(char*));
    int arr_size = 0;

    partition_pair* curr_pair = partition->head;
    while (curr_pair != NULL) {
        int duplicate_found = 0;
        for (int i = 0; i < arr_size; ++i) {
            if (strcmp(keys_selected[i], curr_pair->key) == 0) {
                duplicate_found = 1;
                break;
            }
        }
        if (!duplicate_found) {
            partition_reducer(curr_pair->key, partition_idx);
            if (arr_size == capacity) {
                capacity *= 2;
                keys_selected = realloc(keys_selected, capacity * sizeof(char*));
            }
            keys_selected[arr_size++] = curr_pair->key;
        }
        curr_pair = curr_pair->next;
    }
    free(keys_selected);
}

char* MR_GetNext(char* key, unsigned int partition_idx) {
    const partition* partition = partition_list[partition_idx];

    partition_pair* curr_pair = partition->head;

    while (curr_pair != NULL) {
        if (curr_pair->value != NULL && strcmp(curr_pair->key, key) == 0) {
            char* value = curr_pair->value;
            curr_pair->value = NULL;
            return value;
        }

        curr_pair = curr_pair->next;
    }

    return NULL;
}



void sjf_sorter(const int file_count, int to_sort[][2]) {
    int i = 0;

    while (i != file_count) {
        int j = 0;

        while (j != file_count) {
            if (to_sort[i][0] < to_sort[j][0]) {
                const int temp_size = to_sort[j][0];
                const int temp_name = to_sort[j][1];

                to_sort[j][0] = to_sort[i][0];
                to_sort[j][1] = to_sort[i][1];

                to_sort[i][0] = temp_size;
                to_sort[i][1] = temp_name;
            }
            j++;
        }

        i++;
    }
}

int (*sorting_table)[2];

void MR_Run(unsigned int file_count, char* file_names[],
            Mapper mapper, Reducer reducer,
            unsigned int num_workers, unsigned int num_parts) {

    partition_list = malloc(sizeof(partition*)*num_parts);
    partition_array = malloc(sizeof(*partition_array)*num_parts);
    sorting_table = malloc(sizeof(*sorting_table)*file_count);

    max_parts = num_parts;
    partition_reducer = reducer;

    partition* curr = NULL;
    int incr = 0;

    while (num_parts != incr) {
        curr = malloc(sizeof(partition));
        curr->head = NULL;
        curr->size = 0;
        pthread_mutex_init(&curr->partition_mutex, NULL);

        partition_list[incr] = curr;
        partition_array[incr][0] = 0;
        partition_array[incr][1] = incr;
        incr++;
    }


    /*
        Creating a list of the stats of the files, then having the idx of the file_names next
        to them in matrix form -> sorting with (i, j)
     */
    for (int i = 0; i < file_count; ++i) {
        struct stat st;
        stat(file_names[i], &st);
        const long file_size = st.st_size;

        sorting_table[i][0] = file_size; // file_size
        sorting_table[i][1] = i; // and then i
    }

    sjf_sorter(file_count, sorting_table);


    // Calling jobs
    ThreadPool_t* thread_pool = ThreadPool_create(num_workers);

    for (int i = 0; i < file_count; ++i)
        ThreadPool_add_job(thread_pool, (thread_func_t) mapper, file_names[sorting_table[i][1]]);

    ThreadPool_check(thread_pool);

    // Calling reduce_jobs
    sjf_sorter(num_parts, partition_array);

    for (int i =0; i < num_parts; ++i)
        ThreadPool_add_job(thread_pool, MR_Reduce, partition_array + i);

    ThreadPool_check(thread_pool);
    ThreadPool_destroy(thread_pool);

    // free everything slop
    for (int i = 0; i < num_parts; ++i) {
        partition_pair* pair = partition_list[i]->head;
        while (pair != NULL) {
            partition_pair* next = pair->next;
            free(pair->key); free(pair->value); free(pair);
            pair = next;
        }
        pthread_mutex_destroy(&partition_list[i]->partition_mutex);
        free(partition_list[i]);
    }
    free(partition_list);
    free(partition_array);

    free(sorting_table);
}