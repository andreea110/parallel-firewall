// SPDX-License-Identifier: BSD-3-Clause

#include <fcntl.h>
#include <pthread.h>
#include <unistd.h>

#include "consumer.h"
#include "packet.h"
#include "ring_buffer.h"
#include "utils.h"

void consumer_thread(so_consumer_ctx_t *ctx) {
  /* TODO: implement consumer thread */
  // char packet[PKT_SZ];

  struct so_packet_t packet;

  while (1) {
    ssize_t ret = ring_buffer_dequeue(ctx->producer_rb, &packet, PKT_SZ);
    if (ret == -1) {
      break;
    }
    // printf("Consumer got packet with timestamp %lu\n", packet.hdr.timestamp);

    so_action_t action = process_packet(&packet);
    unsigned long hash = packet_hash(&packet);
    unsigned long timestamp = packet.hdr.timestamp;

    // char write_buffer[PKT_SZ];

    pthread_mutex_lock(ctx->write_mutex);

    fprintf(ctx->out_file, "%s %016lx %lu\n", RES_TO_STR(action), hash,
            timestamp);

    pthread_mutex_unlock(ctx->write_mutex);
  }
}

int create_consumers(pthread_t *tids, int num_consumers,
                     struct so_ring_buffer_t *rb, const char *out_filename) {

  FILE *out_file = fopen(out_filename, "w");

  pthread_mutex_t *mutex = malloc(sizeof(pthread_mutex_t));
  pthread_mutex_init(mutex, NULL);

  for (int i = 0; i < num_consumers; i++) {
    so_consumer_ctx_t *ctx = malloc(sizeof(so_consumer_ctx_t));
    ctx->producer_rb = rb;
    ctx->out_file = out_file;
    ctx->write_mutex = mutex;

    pthread_create(&tids[i], NULL, (void *)consumer_thread, (void *)ctx);

    /*
     * TODO: Launch consumer threads
     **/
  }

  return num_consumers;
}
