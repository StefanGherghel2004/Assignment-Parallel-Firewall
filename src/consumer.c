// SPDX-License-Identifier: BSD-3-Clause

#include <pthread.h>
#include <fcntl.h>
#include <unistd.h>

#include "consumer.h"
#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"

void consumer_thread(so_consumer_ctx_t *ctx)
{
	char buffer[PKT_SZ], out_buf[PKT_SZ];
    ssize_t sz;
    int len;

    while ((sz = ring_buffer_dequeue(ctx->producer_rb, buffer, PKT_SZ)) > 0) {
        struct so_packet_t *pkt = (struct so_packet_t *)buffer;

        int action = process_packet(pkt);
        unsigned long hash = packet_hash(pkt);

        pthread_mutex_lock(&ctx->producer_rb->mutex);

        while (ctx->producer_rb->timestamps.head == NULL || peek_head(&ctx->producer_rb->timestamps) != pkt->hdr.timestamp) {
            pthread_cond_wait(&ctx->producer_rb->extra_conditional, &ctx->producer_rb->mutex);
        }

        if (peek_head(&ctx->producer_rb->timestamps) == pkt->hdr.timestamp) {
            timestamp_list_remove_head(&ctx->producer_rb->timestamps);
            pthread_cond_broadcast(&ctx->producer_rb->extra_conditional);
        }

        pthread_mutex_unlock(&ctx->producer_rb->mutex);

        len = snprintf(out_buf, sizeof(out_buf), "%s %016lx %lu\n",
                       RES_TO_STR(action), hash, pkt->hdr.timestamp);
        write(ctx->out_fd, out_buf, len);
    }

    pthread_exit(NULL);
}

int create_consumers(pthread_t *tids,
					 int num_consumers,
					 struct so_ring_buffer_t *rb,
					 const char *out_filename)
{
	so_consumer_ctx_t *contexts = calloc(num_consumers, sizeof(so_consumer_ctx_t));

	DIE(contexts == NULL, "calloc contexts");

	int out_fd = open(out_filename, O_RDWR | O_CREAT | O_TRUNC, 0666);

	DIE(out_fd < 0, "open output");

	for (int i = 0; i < num_consumers; i++) {
		contexts[i].producer_rb = rb;
		contexts[i].out_fd = out_fd;

		if (pthread_create(&tids[i], NULL, (void *(*)(void *))consumer_thread, &contexts[i]) != 0) {
			free(contexts);
			return -1;
		}
	}

	return num_consumers;
}
