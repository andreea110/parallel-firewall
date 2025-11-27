// SPDX-License-Identifier: BSD-3-Clause

#include <fcntl.h>
#include <pthread.h>
#include <unistd.h>

#include "consumer.h"
#include "packet.h"
#include "ring_buffer.h"
#include "utils.h"

static int compare_entries(const void *a, const void *b) {
  const pack_t *entry_a = (const pack_t *)a;
  const pack_t *entry_b = (const pack_t *)b;

  if (entry_a->timestamp < entry_b->timestamp)
    return -1;
  if (entry_a->timestamp > entry_b->timestamp)
    return 1;
  return 0;
}

void consumer_thread(so_consumer_ctx_t *ctx) {
  /* TODO: implement consumer thread */
  // char packet[PKT_SZ];

  struct so_packet_t packet;

  while (1) {
    ssize_t ret = ring_buffer_dequeue(ctx->producer_rb, &packet, PKT_SZ);
    buffer_t *buff = ctx->log->buff_a;

    if (ret == -1) {
      buff->packs[ctx->id].valid = 0;
      pthread_barrier_wait(ctx->log->barrier);
      if (ctx->id == 0) {
        // pthread_mutex_lock(ctx->log->file_mutex);
        // sort the buffer by timestamp
        qsort(buff->packs, ctx->num_threads, sizeof(pack_t), compare_entries);
        // write to the file
        for (int i = 0; i < ctx->num_threads; i++) {
          pack_t pack = buff->packs[i];
          if (pack.valid) {
            fprintf(ctx->log->out_file, "%s %016lx %lu\n",
                    RES_TO_STR(pack.action), pack.hash, pack.timestamp);
          }
        }
        fflush(ctx->log->out_file);
        // pthread_mutex_unlock(ctx->log->file_mutex);
      }
      pthread_barrier_wait(ctx->log->barrier);
      return;
    }

    // proceses the packet
    so_action_t action = process_packet(&packet);
    unsigned long hash = packet_hash(&packet);
    unsigned long timestamp = packet.hdr.timestamp;

    // add the packet in the write buffer
    // pthread_mutex_lock(buff->mutex);
    int idx = ctx->id;
    if (idx < buff->MAX_SIZE) {
      buff->packs[idx].action = action;
      buff->packs[idx].hash = hash;
      buff->packs[idx].timestamp = timestamp;
      buff->packs[idx].valid = 1;
    }

    pthread_barrier_wait(ctx->log->barrier);
    // pthread_mutex_unlock(buff->mutex);
    //  if the buffer is full, write the packets to the file
    //  a sigle threacd will write the packets to the file, i ll use the first
    //  one
    if (ctx->id == 0) {
      // pthread_mutex_lock(ctx->log->file_mutex);
      // sort the buffer by timestamp
      qsort(buff->packs, ctx->num_threads, sizeof(pack_t), compare_entries);
      // write to the file
      for (int i = 0; i < ctx->num_threads; i++) {
        pack_t pack = buff->packs[i];
        if (pack.valid) {
          fprintf(ctx->log->out_file, "%s %016lx %lu\n",
                  RES_TO_STR(pack.action), pack.hash, pack.timestamp);
        }
      }
      fflush(ctx->log->out_file);
      // pthread_mutex_unlock(ctx->log->file_mutex);
    }

    // write what remained in the buffer
    pthread_barrier_wait(ctx->log->barrier);
  }
}

int create_consumers(pthread_t *tids, int num_consumers,
                     struct so_ring_buffer_t *rb, const char *out_filename) {

  FILE *out_file = fopen(out_filename, "w");
  // initializez mutex ul
  pthread_mutex_t *mutex = malloc(sizeof(pthread_mutex_t));
  pthread_mutex_init(mutex, NULL);
  // initializez bariera
  int nr_of_threads_for_barrier = num_consumers;
  pthread_barrier_t *barrier = malloc(sizeof(pthread_barrier_t));
  pthread_barrier_init(barrier, NULL, nr_of_threads_for_barrier);
  // initialize the log structure
  log_t *log = malloc(sizeof(log_t));
  log->out_file = out_file;
  log->file_mutex = mutex;
  log->barrier = barrier;
  // arrays for double buffering
  log->buff_a = malloc(sizeof(buffer_t));
  log->buff_b = malloc(sizeof(buffer_t));
  log->buff_a->packs = malloc(sizeof(pack_t) * num_consumers);
  log->buff_a->idx = 0;
  log->buff_a->mutex = malloc(sizeof(pthread_mutex_t));
  pthread_mutex_init(log->buff_a->mutex, NULL);
  log->buff_b->packs = malloc(sizeof(pack_t) * num_consumers);
  log->buff_b->idx = 0;
  log->buff_b->mutex = malloc(sizeof(pthread_mutex_t));
  pthread_mutex_init(log->buff_b->mutex, NULL);
  log->buff_a->MAX_SIZE = num_consumers;
  log->buff_b->MAX_SIZE = num_consumers;
  // the buffer to be write packets into is 1 for a and 2 for b
  // log->write_buffer = 1;

  atomic_bool *writing = malloc(sizeof(atomic_bool));
  atomic_init(writing, false);
  pthread_mutex_t *writing_mutex = malloc(sizeof(pthread_mutex_t));
  pthread_mutex_init(writing_mutex, NULL);
  pthread_cond_t *writing_cond = malloc(sizeof(pthread_cond_t));
  pthread_cond_init(writing_cond, NULL);

  for (int i = 0; i < num_consumers; i++) {

    so_consumer_ctx_t *ctx = malloc(sizeof(so_consumer_ctx_t));
    ctx->producer_rb = rb;
    ctx->log = log;
    ctx->id = i;
    ctx->num_threads = num_consumers;
    ctx->writing = writing;
    ctx->writing_mutex = writing_mutex;
    ctx->writing_cond = writing_cond;
    pthread_create(&tids[i], NULL, (void *)consumer_thread, (void *)ctx);

    /*
     * TODO: Launch consumer threads
     **/
  }

  return num_consumers;
}
