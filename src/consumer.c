// SPDX-License-Identifier: BSD-3-Clause

#include <fcntl.h>
#include <pthread.h>
#include <stdatomic.h>
#include <unistd.h>

#include "consumer.h"
#include "packet.h"
#include "ring_buffer.h"
#include "utils.h"

heap_t *min_heap_create(size_t capacity, int num_threads) {
  heap_t *heap = malloc(sizeof(heap_t));
  heap->packs = malloc(sizeof(struct pack_t) * (capacity + 1));
  heap->size = 1;
  heap->capacity = capacity + 1;

  pthread_mutex_init(&heap->heap_mutex, NULL);
  pthread_cond_init(&heap->heap_full, NULL);
  pthread_cond_init(&heap->thread_full, NULL);
  pthread_mutex_init(&heap->thread_mutex, NULL);
  heap->thread_fv_array = calloc(num_threads, sizeof(int));
  heap->thread_max_pkys_to_write = capacity / num_threads;
  heap->num_threads = num_threads;

  return heap;
}

void heap_insert(heap_t *heap, struct pack_t pkt, int thread_idx) {

  // verific daca threadul curent a inserat nr maxim de pachete
  pthread_mutex_lock(&heap->thread_mutex);
  while (heap->thread_fv_array[thread_idx] >= heap->thread_max_pkys_to_write) {
    pthread_cond_wait(&heap->thread_full, &heap->thread_mutex);
  }
  pthread_mutex_unlock(&heap->thread_mutex);

  pthread_mutex_lock(&heap->heap_mutex);
  while (heap->size >= heap->capacity) {
    pthread_cond_wait(&heap->heap_full, &heap->heap_mutex);
  }
  // insert a packet in a mih heap of packets based on timestamp
  heap->packs[heap->size] = pkt;
  heap->size++;

  int idx = heap->size - 1;
  while (idx > 1) {
    int parent = idx / 2;
    if (heap->packs[parent].timestamp <= heap->packs[idx].timestamp) {
      break;
    }
    struct pack_t temp = heap->packs[parent];
    heap->packs[parent] = heap->packs[idx];
    heap->packs[idx] = temp;
    idx = parent;
  }

  pthread_mutex_unlock(&heap->heap_mutex);
}

pack_t heap_extract_min(heap_t *heap, int thread_idx) {
  pthread_mutex_lock(&heap->heap_mutex);
  pack_t min_pack = heap->packs[1];
  heap->packs[1] = heap->packs[heap->size - 1];
  heap->size--;

  int idx = 1;
  while (1) {
    int left = 2 * idx;
    int right = 2 * idx + 1;
    int smallest = idx;

    if (left < heap->size &&
        heap->packs[left].timestamp < heap->packs[smallest].timestamp) {
      smallest = left;
    }
    if (right < heap->size &&
        heap->packs[right].timestamp < heap->packs[smallest].timestamp) {
      smallest = right;
    }
    if (smallest == idx) {
      break;
    }
    struct pack_t temp = heap->packs[smallest];
    heap->packs[smallest] = heap->packs[idx];
    heap->packs[idx] = temp;
    idx = smallest;
  }
  // decrementez numarul de pachete scrise de threadul curent
  pthread_mutex_lock(&heap->thread_mutex);
  heap->thread_fv_array[thread_idx]--;
  pthread_cond_signal(&heap->thread_full);
  pthread_mutex_unlock(&heap->thread_mutex);

  pthread_mutex_unlock(&heap->heap_mutex);
  pthread_cond_signal(&heap->heap_full);

  return min_pack;
}

void write_to_file(so_consumer_ctx_t *ctx, int number_of_packs) {
  pthread_mutex_lock(ctx->write_mutex);
  for (int i = 0; i < number_of_packs && ctx->heap->size > 1; i++) {
    pack_t min_pack = heap_extract_min(ctx->heap, ctx->thread_idx);
    fprintf(ctx->out_file, "%s %016lx %lu\n", RES_TO_STR(min_pack.action),
            min_pack.hash, min_pack.timestamp);
  }

  pthread_mutex_unlock(ctx->write_mutex);
}

void consumer_thread(so_consumer_ctx_t *ctx) {
  struct so_packet_t packet;

  while (1) {
    ssize_t ret = ring_buffer_dequeue(ctx->producer_rb, &packet, PKT_SZ);
    if (ret == -1) {
      atomic_fetch_sub(ctx->threads_remaining, 1);
      if (atomic_load(ctx->threads_remaining) == 0) {
        write_to_file(ctx, ctx->heap->size - 1);
      }
      break;
    }

    pack_t pack;
    pack.action = process_packet(&packet);
    pack.hash = packet_hash(&packet);
    pack.timestamp = packet.hdr.timestamp;

    if (ctx->heap->size == ctx->heap->capacity) {
      write_to_file(ctx, ctx->heap->size - ctx->num_consumers - 1);
    }
    heap_insert(ctx->heap, pack, ctx->thread_idx);
  }
}

int create_consumers(pthread_t *tids, int num_consumers,
                     struct so_ring_buffer_t *rb, const char *out_filename) {

  FILE *out_file = fopen(out_filename, "w");

  pthread_mutex_t *mutex = malloc(sizeof(pthread_mutex_t));
  pthread_mutex_init(mutex, NULL);

  int heap_capacity = 64;
  heap_t *heap = min_heap_create(heap_capacity, num_consumers);

  atomic_int *threads_remaining = malloc(sizeof(atomic_int));
  atomic_init(threads_remaining, num_consumers);

  for (int i = 0; i < num_consumers; i++) {
    so_consumer_ctx_t *ctx = malloc(sizeof(so_consumer_ctx_t));
    ctx->producer_rb = rb;
    ctx->out_file = out_file;
    ctx->write_mutex = mutex;
    ctx->heap = heap;
    ctx->threads_remaining = threads_remaining;
    ctx->num_consumers = num_consumers;
    ctx->thread_idx = i;

    pthread_create(&tids[i], NULL, (void *)consumer_thread, (void *)ctx);
  }

  /*fclose(out_file);
  free(heap->packs);
  pthread_mutex_destroy(&heap->heap_mutex);
  pthread_cond_destroy(&heap->heap_full);
  free(heap);

  free(threads_remaining);
  pthread_mutex_destroy(mutex);
  free(mutex);*/

  return num_consumers;
}
