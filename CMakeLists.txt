cmake_minimum_required(VERSION 3.31)
project(assignment_two C)

set(CMAKE_C_STANDARD 11)

include_directories(.)

add_executable(assignment_two
        distwc.c
        mapreduce.h
        threadpool.h
        init_map_reduce.c
        init_threadpool.c)
