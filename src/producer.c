// SPDX-License-Identifier: BSD-3-Clause

#include <string.h>
#include <unistd.h>
#include <fcntl.h>

#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"
#include "producer.h"

void publish_data(so_ring_buffer_t *rb, const char *filename)
{
	char buffer[PKT_SZ];
	ssize_t sz;
	int fd;

	fd = open(filename, O_RDONLY);
	DIE(fd < 0, "open");

	while ((sz = read(fd, buffer, PKT_SZ)) != 0) {
		DIE(sz != PKT_SZ, "packet truncated");
		so_packet_t *pkt = (so_packet_t *)buffer;

		pthread_mutex_lock(&rb->mutex);
		timestamp_list_add_tail(&rb->timestamps, pkt->hdr.timestamp);
		
		pthread_mutex_unlock(&rb->mutex);
		/* enequeue packet into ring buffer */
		ring_buffer_enqueue(rb, buffer, sz);


	}

	ring_buffer_stop(rb);
}
