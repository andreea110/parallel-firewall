// SPDX-License-Identifier: BSD-3-Clause

#include <fcntl.h>
#include <pthread.h>
#include <stdatomic.h>
#include <unistd.h>

#include "consumer.h"
#include "packet.h"
#include "ring_buffer.h"
#include "utils.h"

static struct heap_t *HEAP = NULL;

void set_heap(heap_t *heap) { HEAP = heap; }

write_t *create_write_struct(FILE *out_file, int number_of_packs,
                             int num_threads) {
  write_t *write = malloc(sizeof(write_t));
  write->out_file = out_file;
  write->number_of_packs = number_of_packs;
  write->write_mutex = malloc(sizeof(pthread_mutex_t));
  pthread_mutex_init(write->write_mutex, NULL);
  write->threads_remaining = malloc(sizeof(atomic_int));
  atomic_init(write->threads_remaining, num_threads);

  return write;
}

heap_t *min_heap_create(size_t capacity, int num_threads, write_t *write) {
  heap_t *heap = malloc(sizeof(heap_t));
  heap->packs = malloc(sizeof(struct pack_t) * (capacity + 1));
  heap->size = 1;
  heap->capacity = capacity + 1;

  pthread_mutex_init(&heap->heap_mutex, NULL);
  pthread_cond_init(&heap->heap_full, NULL);
  pthread_cond_init(&heap->thread_full, NULL);
  pthread_mutex_init(&heap->thread_mutex, NULL);
  heap->thread_fv_array = calloc(num_threads, sizeof(int));
  heap->thread_finished = calloc(num_threads, sizeof(int));
  heap->thread_max_pks_to_write = capacity / num_threads;
  heap->num_threads = num_threads;
  heap->write_ctx = write;

  return heap;
}

void heap_insert(heap_t *heap, struct pack_t pkt) {

  pthread_mutex_lock(&heap->heap_mutex);
  // verific daca threadul curent a inserat nr maxim de pachete
  while (heap->thread_fv_array[pkt.thread_idx] >=
         heap->thread_max_pks_to_write) {
    pthread_cond_wait(&heap->thread_full, &heap->heap_mutex);
  }

  while (heap->size >= heap->capacity) {
    pthread_cond_wait(&heap->heap_full, &heap->heap_mutex);
  }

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
  // semnalez ca am scris in heap
  heap->thread_fv_array[pkt.thread_idx]++;
  pthread_cond_signal(&heap->heap_full);
  pthread_mutex_unlock(&heap->heap_mutex);
}

pack_t heap_extract_min(heap_t *heap) {

  for (int i = 0; i < heap->num_threads; i++) {
    while (heap->thread_fv_array[i] == 0 &&
           atomic_load(heap->write_ctx->threads_remaining) > 0) {
      pthread_cond_wait(&heap->heap_full, &heap->heap_mutex);
    }
    if (atomic_load(heap->write_ctx->threads_remaining) == 0) {
      break;
    }
  }

  pack_t min_pack = heap->packs[1];
  heap->packs[1] = heap->packs[heap->size - 1];
  heap->size--;

  int idx = 1;
  while (1) {
    int left = 2 * idx;
    int right = 2 * idx + 1;
    int smallest = idx;

    if (left < (int)heap->size &&
        heap->packs[left].timestamp < heap->packs[smallest].timestamp) {
      smallest = left;
    }
    if (right < (int)heap->size &&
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

  pthread_mutex_lock(&heap->thread_mutex);
  heap->thread_fv_array[min_pack.thread_idx]--;
  pthread_cond_signal(&heap->thread_full);
  pthread_mutex_unlock(&heap->thread_mutex);

  return min_pack;
}

static int can_write_packet(heap_t *heap) {
  // verific daca toate threadurile active au cel putin un pachet in heap,
  // daca un thread are 0 pachete, se poate sa proceseze unul cu timestamp mai
  // mic
  int remaining = atomic_load(heap->write_ctx->threads_remaining);
  if (remaining == 0) {
    return 1; // toate threadurile au terminat, e safe sa scriu
  }

  for (int i = 0; i < heap->num_threads; i++) {
    // ignor thread urile care au terminat
    if (heap->thread_finished[i]) {
      continue;
    }
    if (heap->thread_fv_array[i] == 0) {
      return 0; // thread ul i nu are pachete in heap
    }
  }
  return 1;
}

void *write_to_file(void *arg) {
  heap_t *heap = (heap_t *)arg;

  while (1) {
    pthread_mutex_lock(&heap->heap_mutex);

    // astept pana cand heap ul are cel putin un pachet
    while (heap->size == 1 &&
           atomic_load(heap->write_ctx->threads_remaining) > 0) {
      pthread_cond_wait(&heap->heap_full, &heap->heap_mutex);
    }

    // daca nu mai sunt thread uri active si heap ul e gol, am terminat
    if (heap->size == 1 &&
        atomic_load(heap->write_ctx->threads_remaining) == 0) {
      pthread_mutex_unlock(&heap->heap_mutex);
      break;
    }

    if (heap->size > 1) {

      if (!can_write_packet(heap)) {
        pthread_cond_wait(&heap->heap_full, &heap->heap_mutex);
        pthread_mutex_unlock(&heap->heap_mutex);
        continue;
      }

      pack_t min_pack = heap_extract_min(heap);
      pthread_mutex_unlock(&heap->heap_mutex);

      fprintf(heap->write_ctx->out_file, "%s %016lx %lu\n",
              RES_TO_STR(min_pack.action), min_pack.hash, min_pack.timestamp);
      fflush(heap->write_ctx->out_file);
    } else {
      pthread_mutex_unlock(&heap->heap_mutex);
    }
  }
  return NULL;
}

void consumer_thread(so_consumer_ctx_t *ctx) {
  struct so_packet_t packet;

  while (1) {
    ssize_t ret = ring_buffer_dequeue(ctx->producer_rb, &packet, PKT_SZ);
    if (ret == -1) {
      pthread_mutex_lock(&ctx->heap->heap_mutex);
      ctx->heap->thread_finished[ctx->thread_idx] = 1;
      pthread_mutex_unlock(&ctx->heap->heap_mutex);
      atomic_fetch_sub(ctx->heap->write_ctx->threads_remaining, 1);
      pthread_cond_signal(&ctx->heap->heap_full);
      break;
    }

    pack_t pack;
    pack.action = process_packet(&packet);
    pack.hash = packet_hash(&packet);
    pack.timestamp = packet.hdr.timestamp;
    pack.thread_idx = ctx->thread_idx;

    heap_insert(ctx->heap, pack);
  }
}

int create_consumers(pthread_t *tids, int num_consumers,
                     struct so_ring_buffer_t *rb, const char *out_filename) {

  pthread_mutex_t *mutex = malloc(sizeof(pthread_mutex_t));
  pthread_mutex_init(mutex, NULL);

  (void)out_filename;

  for (int i = 0; i < num_consumers; i++) {
    so_consumer_ctx_t *ctx = malloc(sizeof(so_consumer_ctx_t));
    ctx->producer_rb = rb;
    ctx->write_mutex = mutex;
    ctx->heap = HEAP;
    ctx->num_consumers = num_consumers;
    ctx->thread_idx = i;

    pthread_create(&tids[i], NULL, (void *)consumer_thread, (void *)ctx);
  }

  return num_consumers;
}
