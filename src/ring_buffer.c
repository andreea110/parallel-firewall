// SPDX-License-Identifier: BSD-3-Clause

#include "ring_buffer.h"
#include <stdlib.h>

int ring_buffer_init(so_ring_buffer_t *ring, size_t cap) {
  /* TODO: implement ring_buffer_init */
  ring->data = malloc(cap);
  ring->len = 0;
  ring->read_pos = 0;
  ring->write_pos = 0;
  ring->cap = cap;
  ring->stopped = 0;

  //ring->next_seq = 0;
  //ring->seq_array = malloc(cap * sizeof(unsigned int));
  pthread_mutex_init(&ring->mutex, NULL);
  pthread_cond_init(&ring->can_read, NULL);
  pthread_cond_init(&ring->can_write, NULL);

  return 1;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size) {
  /* TODO: implement ring_buffer_enqueue */
  pthread_mutex_lock(&ring->mutex);
  while (ring->len == ring->cap) {
    pthread_cond_wait(&ring->can_write, &ring->mutex);
  }
  memcpy(ring->data + ring->write_pos, data, size);
  ring->write_pos = (ring->write_pos + size) % (ring->cap);
  ring->len++;
  pthread_mutex_unlock(&ring->mutex);
  pthread_cond_signal(&ring->can_read);

  return 0;
}

ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size) {
  /* TODO: Implement ring_buffer_dequeue */

  pthread_mutex_lock(&ring->mutex);

  if (ring->stopped && ring->len == 0) {
    pthread_mutex_unlock(&ring->mutex);
    return -1;
  }
  while (ring->len == 0) {
    pthread_cond_wait(&ring->can_read, &ring->mutex);
    if (ring->stopped && ring->len == 0) {
      pthread_mutex_unlock(&ring->mutex);
      return -1;
    }
  }
  memcpy(data, ring->data + ring->read_pos, size);
  ring->read_pos = (ring->read_pos + size) % (ring->cap);
  ring->len--;
  pthread_mutex_unlock(&ring->mutex);
  pthread_cond_signal(&ring->can_write);

  return 0;
}

void ring_buffer_destroy(so_ring_buffer_t *ring) {
  /* TODO: Implement ring_buffer_destroy */
  free(ring->data);
  pthread_mutex_destroy(&ring->mutex);
  pthread_cond_destroy(&ring->can_read);
  pthread_cond_destroy(&ring->can_write);
}

void ring_buffer_stop(so_ring_buffer_t *ring) {
  /* TODO: Implement ring_buffer_stop */
  ring->stopped = 1;
  pthread_cond_broadcast(&ring->can_read);
}
