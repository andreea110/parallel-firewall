// SPDX-License-Identifier: BSD-3-Clause

#include "ring_buffer.h"
// #include "packet.h"
#include <stdlib.h>

int ring_buffer_init(so_ring_buffer_t *ring, size_t cap) {
  /* TODO: implement ring_buffer_init */
  ring->data = malloc(cap);
  ring->read_pos = 0;
  ring->write_pos = 0;
  ring->cap = cap;
  ring->stopped = 0;

  pthread_mutex_init(&ring->read_mutex, NULL);
  pthread_mutex_init(&ring->write_mutex, NULL);
  pthread_cond_init(&ring->can_read, NULL);
  pthread_cond_init(&ring->can_write, NULL);

  return 1;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size) {
  /* TODO: implement ring_buffer_enqueue */
  pthread_mutex_lock(&ring->write_mutex);
  while ((ring->write_pos + size) % ring->cap == ring->read_pos) {
    pthread_cond_wait(&ring->can_write, &ring->write_mutex);
  }
  memcpy(ring->data + ring->write_pos, data, size);

  // size_t packet_index = ring->write_pos;
  // ring->seq_array[packet_index] = ring->next_seq++;

  ring->write_pos = (ring->write_pos + size) % (ring->cap);
  // ring->len += size;
  pthread_mutex_unlock(&ring->write_mutex);
  pthread_cond_signal(&ring->can_read);

  return 0;
}

ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size) {
  /* TODO: Implement ring_buffer_dequeue */

  pthread_mutex_lock(&ring->read_mutex);

  if (ring->stopped && (ring->read_pos == ring->write_pos)) {
    pthread_mutex_unlock(&ring->read_mutex);
    return -1;
  }

  while (ring->read_pos == ring->write_pos) {
    if (ring->stopped) {
      pthread_mutex_unlock(&ring->read_mutex);
      return -1;
    }
    pthread_cond_wait(&ring->can_read, &ring->read_mutex);
    if (ring->stopped && (ring->read_pos == ring->write_pos)) {
      pthread_mutex_unlock(&ring->read_mutex);
      return -1;
    }
  }
  memcpy(data, ring->data + ring->read_pos, size);

  ring->read_pos = (ring->read_pos + size) % (ring->cap);
  // ring->len -= size;
  pthread_mutex_unlock(&ring->read_mutex);
  pthread_cond_signal(&ring->can_write);

  return 0;
}

void ring_buffer_destroy(so_ring_buffer_t *ring) {
  /* TODO: Implement ring_buffer_destroy */
  free(ring->data);
  pthread_mutex_destroy(&ring->read_mutex);
  pthread_mutex_destroy(&ring->write_mutex);
  pthread_cond_destroy(&ring->can_read);
  pthread_cond_destroy(&ring->can_write);
}

void ring_buffer_stop(so_ring_buffer_t *ring) {
  /* TODO: Implement ring_buffer_stop */
  // pthread_mutex_lock(&ring->mutex);
  ring->stopped = 1;
  pthread_cond_broadcast(&ring->can_read);
  // pthread_mutex_unlock(&ring->mutex);
}