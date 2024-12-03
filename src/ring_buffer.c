// SPDX-License-Identifier: BSD-3-Clause

#include "ring_buffer.h"
#include <string.h>
#include <stdlib.h>
#include <pthread.h>
#include "utils.h"

int ring_buffer_init(so_ring_buffer_t *ring, size_t cap)
{
	/* TODO: implement ring_buffer_init */
	ring->data = malloc(cap);
	DIE(ring->data == NULL, "malloc data");

	ring->read_pos = 0;
	ring->write_pos = 0;
	ring->len = 0;
	ring->cap = cap;

	pthread_mutex_init(&ring->mutex, NULL);
	pthread_cond_init(&ring->not_empty, NULL);
	pthread_cond_init(&ring->not_full, NULL);
	ring->stopped = 0;

	ring->array[20000];
	ring->timestamp_idx = 0;
	ring->first_timestamp_idx = 0;
	return 0;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: implement ring_buffer_enqueue */
	pthread_mutex_lock(&ring->mutex);

	while (ring->len + size > ring->cap && !ring->stopped) {
		pthread_cond_wait(&ring->not_full, &ring->mutex);
	}

	if (ring->stopped) {
		pthread_mutex_unlock(&ring->mutex);
		return -1;
	}

	memcpy(ring->data + ring->write_pos, data, size);
	ring->write_pos = (ring->write_pos + size) % ring->cap;
	ring->len += size;

	pthread_cond_signal(&ring->not_empty);
	pthread_mutex_unlock(&ring->mutex);

	return size;
}

ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: Implement ring_buffer_dequeue */
	pthread_mutex_lock(&ring->mutex);

	while (ring->len < size && !ring->stopped) {
		pthread_cond_wait(&ring->not_empty, &ring->mutex);
	}

	if (ring->len < size && ring->stopped) {
		pthread_mutex_unlock(&ring->mutex);
		return -1;
	}

	memcpy(data, ring->data + ring->read_pos, size);
	ring->read_pos = (ring->read_pos + size) % ring->cap;
	ring->len -= size;

	pthread_cond_signal(&ring->not_full);
	pthread_mutex_unlock(&ring->mutex);

	return size;
}

void ring_buffer_destroy(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_destroy */
	free(ring->data);
	pthread_mutex_destroy(&ring->mutex);
	pthread_cond_destroy(&ring->not_empty);
	pthread_cond_destroy(&ring->not_full);
}

void ring_buffer_stop(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_stop */
	//pthread_mutex_lock(&ring->mutex);
	ring->stopped = 1;
	pthread_cond_broadcast(&ring->not_empty);
	pthread_cond_broadcast(&ring->not_full);
	//pthread_mutex_unlock(&ring->mutex);
}
