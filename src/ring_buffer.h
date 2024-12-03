/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef __SO_RINGBUFFER_H__
#define __SO_RINGBUFFER_H__

#include <sys/types.h>
#include <string.h>

#include <pthread.h>

typedef struct timestamp_t {
	unsigned long timestamp;
	struct timestamp_t *next;
}timestamp_t;

typedef struct timestamp_list_t {
	timestamp_t *head;
	timestamp_t *tail;
}timestamp_list_t;


typedef struct so_ring_buffer_t {
	char *data;

	size_t read_pos;
	size_t write_pos;

	size_t len;
	size_t cap;

	int stopped;

	pthread_mutex_t mutex;
	pthread_cond_t not_empty;
	pthread_cond_t not_full;
	timestamp_list_t timestamps;
	pthread_cond_t extra_conditional;

	//unsigned long *timestamps; // Array to store timestamps
    //size_t ts_read_pos;        // Read position for timestamps
    //size_t ts_write_pos;       // Write position for timestamps

	/* TODO: Add syncronization primitives */
} so_ring_buffer_t;

int     ring_buffer_init(so_ring_buffer_t *rb, size_t cap);
ssize_t ring_buffer_enqueue(so_ring_buffer_t *rb, void *data, size_t size);
ssize_t ring_buffer_dequeue(so_ring_buffer_t *rb, void *data, size_t size);
void    ring_buffer_destroy(so_ring_buffer_t *rb);
void    ring_buffer_stop(so_ring_buffer_t *rb);

// New functions for managing timestamp list
void    timestamp_list_init(timestamp_list_t *list);
void    timestamp_list_add_tail(timestamp_list_t *list, unsigned long timestamp);
unsigned long timestamp_list_remove_head(timestamp_list_t *list);
unsigned long peek_head(timestamp_list_t *list);
#endif /* __SO_RINGBUFFER_H__ */
