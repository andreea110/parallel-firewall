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
  struct so_packet_t packet;

  while (1) {
    ssize_t ret = ring_buffer_dequeue(ctx->producer_rb, &packet, PKT_SZ);

    if (ret == -1) {
      break;
    }

    so_action_t action = process_packet(&packet);
    unsigned long hash = packet_hash(&packet);
    unsigned long timestamp = packet.hdr.timestamp;

    buffer_t *buff = ctx->log->active_buff;
    pthread_mutex_lock(buff->mutex);
    int idx = buff->idx++;
    pthread_mutex_unlock(buff->mutex);

    if (idx < buff->MAX_SIZE) {
      buff->packs[idx].action = action;
      buff->packs[idx].hash = hash;
      buff->packs[idx].timestamp = timestamp;
      buff->packs[idx].valid = 1;
    }

    if (idx + 1 >= buff->MAX_SIZE) {
      pthread_barrier_wait(ctx->log->barrier);

      if (ctx->id == 0) {
        buffer_t *write_buff = ctx->log->active_buff;

        if (ctx->log->active_buff == ctx->log->buff_a) {
          ctx->log->active_buff = ctx->log->buff_b;
        } else {
          ctx->log->active_buff = ctx->log->buff_a;
        }
        ctx->log->active_buff->idx = 0;

        qsort(write_buff->packs, write_buff->idx, sizeof(pack_t),
              compare_entries);
        for (int i = 0; i < write_buff->idx; i++) {
          if (write_buff->packs[i].valid) {
            fprintf(ctx->log->out_file, "%s %016lx %lu\n",
                    RES_TO_STR(write_buff->packs[i].action),
                    write_buff->packs[i].hash, write_buff->packs[i].timestamp);
          }
        }
        fflush(ctx->log->out_file);
        ctx->log->write_count++;
      }

      pthread_barrier_wait(ctx->log->barrier);
    }
  }

  pthread_barrier_wait(ctx->log->barrier);

  if (ctx->id == 0) {
    buffer_t *final_buff = ctx->log->active_buff;
    if (final_buff->idx > 0) {
      qsort(final_buff->packs, final_buff->idx, sizeof(pack_t),
            compare_entries);
      for (int i = 0; i < final_buff->idx; i++) {
        if (final_buff->packs[i].valid) {
          fprintf(ctx->log->out_file, "%s %016lx %lu\n",
                  RES_TO_STR(final_buff->packs[i].action),
                  final_buff->packs[i].hash, final_buff->packs[i].timestamp);
        }
      }
      fflush(ctx->log->out_file);
    }
  }

  pthread_barrier_wait(ctx->log->barrier);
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
  log->buff_a->packs = malloc(sizeof(pack_t) * 15000);
  log->buff_a->idx = 0;
  log->buff_a->mutex = malloc(sizeof(pthread_mutex_t));
  pthread_mutex_init(log->buff_a->mutex, NULL);
  log->buff_b->packs = malloc(sizeof(pack_t) * 15000);
  log->buff_b->idx = 0;
  log->buff_b->mutex = malloc(sizeof(pthread_mutex_t));
  pthread_mutex_init(log->buff_b->mutex, NULL);
  log->buff_a->MAX_SIZE = 15000;
  log->buff_b->MAX_SIZE = 15000;
  log->active_buff = log->buff_a;
  log->write_count = 0;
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
