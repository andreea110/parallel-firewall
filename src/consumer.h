/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef __SO_CONSUMER_H__
#define __SO_CONSUMER_H__

#include "packet.h"
#include "ring_buffer.h"
// #include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>

typedef struct pack_t {
  so_action_t action;
  unsigned long hash;
  unsigned long timestamp;
  int valid;
} pack_t;

typedef struct buffer_t {
  pack_t *packs;
  int idx;
  pthread_mutex_t *mutex;
  int MAX_SIZE;
} buffer_t;

typedef struct log_t {
  FILE *out_file;
  pthread_mutex_t *file_mutex;
  pthread_barrier_t *barrier;
  // arrays for double buffering
  buffer_t *buff_a;
  buffer_t *buff_b;
  // the buffer to be write packets into
  // int write_buffer;
} log_t;

typedef struct so_consumer_ctx_t {
  struct so_ring_buffer_t *producer_rb;
  log_t *log;
  int id;
  int num_threads;

  atomic_bool *writing;
  atomic_int *threads_done;
  pthread_mutex_t *writing_mutex;
  pthread_cond_t *writing_cond;

  /* TODO: add synchronization primitives for timestamp ordering */

} so_consumer_ctx_t;

int create_consumers(pthread_t *tids, int num_consumers, so_ring_buffer_t *rb,
                     const char *out_filename);

#endif /* __SO_CONSUMER_H__ */
