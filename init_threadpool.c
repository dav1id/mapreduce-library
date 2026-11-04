#include "threadpool.h"
#include <stdlib.h>

pthread_mutex_t lock_mutex;

pthread_cond_t thread_pool_filled;
pthread_cond_t no_threads_running;

extern pthread_cond_t mapper_using_mutex;

static int num_threads_working = 0;

void* Thread_run(ThreadPool_t *tp) {
    ThreadPool_job_queue_t* jobs = &tp->jobs;

    while (1) {
        pthread_mutex_lock(&lock_mutex);

        while (jobs->size == 0)
            pthread_cond_wait(&thread_pool_filled, &lock_mutex);

        //Run a job here
        num_thread_working += 1;
        ThreadPool_job_t* job = ThreadPool_get_job(tp);
        pthread_mutex_unlock(&lock_mutex);

        job->func(job->arg);
        free(job);

        num_thread_working -= 1;
        if (jobs->size == 0 && num_threads_working == 0)
            pthread_cond_signal(&no_threads_running);
    }
}

ThreadPool_job_t* ThreadPool_get_job(ThreadPool_t* tp) {
    ThreadPool_job_queue_t* jobs = &tp->jobs;

    ThreadPool_job_t* head = jobs->head;
    ThreadPool_job_t* last = head->next == NULL ? NULL : head->next;

    jobs->head = last; jobs->size -= 1;

    // No more jobs that init_map_reduce can do

    return head;
}

static int threads_created;

ThreadPool_t* ThreadPool_create(unsigned int num) {
    ThreadPool_t* thread_pool = malloc(sizeof(ThreadPool_t));
    pthread_mutex_init(&lock_mutex, NULL);
    pthread_cond_init(&thread_pool_filled, NULL);

    thread_pool->threads = malloc(sizeof(pthread_t)*num);
    threads_created = num;

    thread_pool->jobs.head = NULL;
    thread_pool->jobs.size = 0;

    for (int i = 0; i < num; ++i)
        pthread_create(&thread_pool->threads[i], NULL, (void *(*)(void *)) Thread_run, thread_pool);

    // do I care if this terminates?

    return thread_pool;
}


bool ThreadPool_add_job(ThreadPool_t* tp, thread_func_t func, void* arg) {
    // need a mutex lock for threadPool to add a job to thread_pool
    pthread_mutex_lock(&lock_mutex);

    ThreadPool_job_queue_t* job_queue = &tp->jobs;
    ThreadPool_job_t* job = malloc(sizeof(ThreadPool_job_t));

    job->func = func; job->arg = arg;
    job->next = NULL;

    if (job_queue->head != NULL) {
        ThreadPool_job_t* curr = job_queue->head;
        while (curr->next != NULL)
            curr = curr->next;

        curr->next = job;
    } else {
        job_queue->head = job;
    }
    job_queue->size += 1;

    pthread_cond_signal(&thread_pool_filled);
    pthread_mutex_unlock(&lock_mutex);
    return true;
}


void ThreadPool_check(ThreadPool_t *tp) {
    ThreadPool_job_queue_t* jobs = tp->jobs;
    pthread_cond_wait(&no_threads_running);
}

void ThreadPool_destroy(ThreadPool_t* tp) {
    ThreadPool_job_queue_t* jobs = tp->jobs;
    pthread_t* threads = tp->threads;

    free(jobs);

    for (int i = 0; i < threads_created; ++i)
        free(threads[0]);

    free(tp);
}