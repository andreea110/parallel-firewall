/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef __SO_CONSUMER_H__
#define __SO_CONSUMER_H__

#include "packet.h"
#include "ring_buffer.h"
#include <stdatomic.h>
#include <stdio.h>

typedef struct write_t {
  FILE *out_file;
  pthread_mutex_t *write_mutex;
  int number_of_packs;
  atomic_int *threads_remaining;
} write_t;

typedef struct heap_t {
  struct pack_t *packs;
  size_t size;
  size_t capacity;
  pthread_mutex_t heap_mutex;
  pthread_cond_t heap_full;
  // campuri pt threads
  pthread_mutex_t thread_mutex;
  pthread_cond_t thread_full;

  int *thread_fv_array;
  int thread_max_pks_to_write;

  int num_threads;
  // cam pentru scrierea in fisier
  write_t *write_ctx;

} heap_t;

typedef struct pack_t {
  so_action_t action;
  unsigned long hash;
  unsigned long timestamp;
  int thread_idx;
} pack_t;

typedef struct so_consumer_ctx_t {
  struct so_ring_buffer_t *producer_rb;
  FILE *out_file;
  heap_t *heap;

  int num_consumers;
  int thread_idx;

  /* TODO: add synchronization primitives for timestamp ordering */
  pthread_mutex_t *write_mutex;
  // pthread_mutex_t *threads_mutex;
  // pthread_cond_t *threads_cond;

} so_consumer_ctx_t;

int create_consumers(pthread_t *tids, int num_consumers, so_ring_buffer_t *rb,
                     const char *out_filename);
heap_t *min_heap_create(size_t capacity, int num_threads, write_t *write);
void set_heap(heap_t *heap);
void *write_to_file(heap_t *heap);
write_t *create_write_struct(FILE *out_file, int number_of_packs,
                             int num_threads);

#endif /* __SO_CONSUMER_H__ */
