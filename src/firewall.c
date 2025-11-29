// SPDX-License-Identifier: BSD-3-Clause

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/types.h>
#include <sys/wait.h>

#include "consumer.h"
#include "log/log.h"
#include "packet.h"
#include "producer.h"
#include "ring_buffer.h"
#include "utils.h"

#define SO_RING_SZ (PKT_SZ * 1000)

pthread_mutex_t MUTEX_LOG;

void log_lock(bool lock, void *udata) {
  pthread_mutex_t *LOCK = (pthread_mutex_t *)udata;

  if (lock)
    pthread_mutex_lock(LOCK);
  else
    pthread_mutex_unlock(LOCK);
}

void __attribute__((constructor)) init() {
  pthread_mutex_init(&MUTEX_LOG, NULL);
  log_set_lock(log_lock, &MUTEX_LOG);
}

void __attribute__((destructor)) dest() { pthread_mutex_destroy(&MUTEX_LOG); }

int main(int argc, char **argv) {
  so_ring_buffer_t ring_buffer;
  int num_consumers, threads, rc;
  pthread_t *thread_ids = NULL;

  if (argc < 4) {
    fprintf(stderr,
            "Usage %s <input-file> <output-file> <num-consumers:1-32>\n",
            argv[0]);
    exit(EXIT_FAILURE);
  }

  rc = ring_buffer_init(&ring_buffer, SO_RING_SZ);
  DIE(rc < 0, "ring_buffer_init");

  num_consumers = strtol(argv[3], NULL, 10);

  if (num_consumers <= 0 || num_consumers > 32) {
    fprintf(stderr, "num-consumers [%d] must be in the interval [1-32]\n",
            num_consumers);
    exit(EXIT_FAILURE);
  }

  thread_ids = calloc(num_consumers, sizeof(pthread_t));
  DIE(thread_ids == NULL, "calloc pthread_t");

  /* create consumer threads */
  threads = create_consumers(thread_ids, num_consumers, &ring_buffer, argv[2]);

  /* start publishing data */
  publish_data(&ring_buffer, argv[1]);

  // aloc memorie pt thread ul de scriere
  pthread_t *thread_writer = malloc(sizeof(pthread_t));
  DIE(thread_writer == NULL, "malloc thread_writer");

  // create write struct pentru heap
  int num_packs_to_write = 16;
  FILE *out_file = fopen(argv[2], "w");
  write_t *write =
      create_write_struct(out_file, num_packs_to_write, num_consumers);

  // creez heap ul
  heap_t *heap_str = min_heap_create(64, num_consumers, write);
  set_heap(heap_str);

  /* create a thread for writing remaining data to file */
  int ret = pthread_create(thread_writer, NULL, (void *)write_to_file,
                           (void *)heap_str);
  DIE(ret != 0, "pthread_create writer");

  /* TODO: wait for child threads to finish execution*/
  int i = 0;
  while (i < num_consumers) {
    pthread_join(thread_ids[i], NULL);
    i++;
  }
  pthread_join(*thread_writer, NULL);

  free(thread_ids);

  return 0;
}
