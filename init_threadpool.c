#include "threadpool.h"
#include <stdlib.h>


ThreadPool_t* Thread_run(ThreadPool_t *tp) {

}

ThreadPool_t* ThreadPool_get_job(ThreadPool_t* tp) {

}

ThreadPool_t* ThreadPool_create(unsigned int num) {
    ThreadPool_t* thread_pool = malloc(sizeof(ThreadPool_t));

    thread_pool->threads = malloc(sizeof(thread_t)*num);
    thread_pool->jobs = malloc(sizeof(thread_pool)*num);

    for (int i = 0; i < num; ++i) {
        pthread_t thread_id;
        int arguments[];

        if (pthread_create(&thread_id, NULL, Thread_run, (void *) arguments[0]) < 0) {
        }
    }

    for (int i = 0; i < num; ++i) // do I care if this terminates?
        pthread_join(thread_pool->threads[i]);
}

