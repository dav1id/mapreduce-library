#include "threadpool.h"
#include <stdlib.h>

pthread_mutex_t lock_mutex;
pthread_cond_t thread_pool_filled;

ThreadPool_t* Thread_run(ThreadPool_t *tp) {
    ThreadPool_job_queue_t* jobs = tp->jobs;

    pthread_mutex_lock(&lock_mutex);

    if (jobs->size == 0)
        pthread_cond_wait(&thread_pool_filled, &lock_mutex);

    //Run a job here
    const ThreadPool_job_t* job = ThreadPool_get_job(tp);
    job->func(job->arg);
    free(job);

    pthread_mutex_unlock(&lock_mutex);
}

ThreadPool_job_t* ThreadPool_get_job(ThreadPool_t* tp) {
    ThreadPool_job_queue_t* jobs = tp->jobs;

    ThreadPool_job_t* head = jobs->head;
    ThreadPool_job_t* last = head->next == NULL ? NULL : head->next;

    jobs->head = last; jobs->size -= 1;
    return head;
}

ThreadPool_t* ThreadPool_create(unsigned int num) {
    ThreadPool_t* thread_pool = malloc(sizeof(ThreadPool_t));
    pthread_mutex_init(&mutex_lock, NULL);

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


bool ThreadPool_add_job(ThreadPool_t* tp, thread_func_t func, void* arg) {
    // need a mutex lock for threadPool to add a job to thread_pool
    pthread_mutex_lock(&mutex);

    ThreadPool_job_queue_t* job_queue = tp->jobs;
    ThreadPool_job_t* job = malloc(sizeof(ThreadPool_job_t));

    job->func = func;
    job->arg = arg;
    job->next = NULL;

    if (tp->head != NULL) {
        ThreadPool_job_t* curr = job_queue->head;
        while (curr->next != null)
            curr = curr->next;

        curr->next = job;
    }
    job_queue->size += 1;

    pthread_cond_signal(&thread_pool_filled);
    pthread_mutex_unlock(&mutex);
}


void ThreadPool_check(ThreadPool_t *tp) {

}

void ThreadPool_destroy(ThreadPool_t* tp) {

}