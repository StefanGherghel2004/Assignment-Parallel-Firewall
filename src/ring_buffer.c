// SPDX-License-Identifier: BSD-3-Clause

#include "ring_buffer.h"
#include <string.h>
#include <stdlib.h>
#include <pthread.h>
#include "utils.h"


unsigned long peek_head(timestamp_list_t *list) {
	timestamp_t *head = list->head;
	if (head) {
		return head->timestamp;
	}
	return -1;
}

void timestamp_list_init(timestamp_list_t *list) {
	list->head = NULL;
	list->tail = NULL;
}

void timestamp_list_add_tail(timestamp_list_t *list, unsigned long timestamp) {
	timestamp_t *new_node = malloc(sizeof(timestamp_t));
	DIE(new_node == NULL, "malloc timestamp");

	new_node->timestamp = timestamp;
	new_node->next = NULL;

	if (list->tail) {
		list->tail->next = new_node;
	} else {
		list->head = new_node;
	}
	list->tail = new_node;
}

unsigned long timestamp_list_remove_head(timestamp_list_t *list) {
	if (!list->head) {
		return 0; // Or any other value to indicate the list is empty
	}

	timestamp_t *old_head = list->head;
	unsigned long timestamp = old_head->timestamp;

	list->head = old_head->next;
	if (!list->head) {
		list->tail = NULL; // List is now empty
	}

	free(old_head);
	return timestamp;
}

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
	pthread_cond_init(&ring->extra_conditional, NULL);
	ring->stopped = 0;

	timestamp_list_init(&ring->timestamps);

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
	pthread_cond_destroy(&ring->extra_conditional);
}

void ring_buffer_stop(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_stop */
	pthread_mutex_lock(&ring->mutex);
	ring->stopped = 1;
	pthread_cond_broadcast(&ring->not_empty);
	pthread_cond_broadcast(&ring->not_full);
	pthread_mutex_unlock(&ring->mutex);
}
