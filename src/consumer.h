/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef __SO_CONSUMER_H__
#define __SO_CONSUMER_H__

#include "packet.h"
#include "ring_buffer.h"
// #include <pthread.h>
#include <stdio.h>

typedef struct so_consumer_ctx_t {
  struct so_ring_buffer_t *producer_rb;
  FILE *out_file;

  /* TODO: add synchronization primitives for timestamp ordering */
  pthread_mutex_t *write_mutex;

} so_consumer_ctx_t;

int create_consumers(pthread_t *tids, int num_consumers, so_ring_buffer_t *rb,
                     const char *out_filename);

#endif /* __SO_CONSUMER_H__ */
