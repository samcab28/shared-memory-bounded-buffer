#define _POSIX_C_SOURCE 200809L
#include "soa.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

static size_t seg_size(uint32_t cap) { return sizeof(soa_shared_t) + cap * sizeof(soa_msg_t); }

/* Exclusive create. On any failure only what THIS call created is undone. */
soa_shared_t *soa_create(const char *name, uint32_t capacity)
{
    int fd = shm_open(name, O_CREAT | O_EXCL | O_RDWR, 0600);
    if (fd < 0) {
        fprintf(stderr, "creator: shm_open(%s): %s\n", name, strerror(errno));
        return NULL; /* EEXIST: existing instance untouched */
    }
    size_t sz = seg_size(capacity);
    soa_shared_t *s = NULL;
    if (ftruncate(fd, (off_t)sz) < 0) { perror("ftruncate"); goto fail; }
    s = mmap(NULL, sz, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    fd = -1;
    if (s == MAP_FAILED) { perror("mmap"); s = NULL; goto fail; }

    memset(s, 0, sz);
    s->magic = SOA_MAGIC;
    s->capacity = capacity;
    s->state = SOA_OPEN;
    s->next_enqueue_seq = s->next_dequeue_seq = 1;

    pthread_mutexattr_t ma;
    pthread_condattr_t ca;
    if (pthread_mutexattr_init(&ma) || pthread_mutexattr_setpshared(&ma, PTHREAD_PROCESS_SHARED) ||
        pthread_mutex_init(&s->mutex, &ma) || pthread_condattr_init(&ca) ||
        pthread_condattr_setpshared(&ca, PTHREAD_PROCESS_SHARED) ||
        pthread_cond_init(&s->not_full, &ca) || pthread_cond_init(&s->not_empty, &ca) ||
        pthread_cond_init(&s->lifecycle, &ca) || pthread_cond_init(&s->pause_cv, &ca)) {
        fprintf(stderr, "creator: pthread init failed\n");
        goto fail;
    }
    s->opened_ns = soa_now_ns(); /* time of OPEN publication */
    __atomic_store_n(&s->ready, 1u, __ATOMIC_RELEASE); /* publish last */
    return s;

fail:
    if (fd >= 0) close(fd);
    if (s) munmap(s, sz);
    shm_unlink(name);
    return NULL;
}

soa_shared_t *soa_attach(const char *name)
{
    int fd = shm_open(name, O_RDWR, 0);
    if (fd < 0) { fprintf(stderr, "shm_open(%s): %s\n", name, strerror(errno)); return NULL; }
    struct stat st;
    if (fstat(fd, &st) < 0 || (size_t)st.st_size < sizeof(soa_shared_t)) {
        fprintf(stderr, "%s: instance not initialised\n", name);
        close(fd);
        return NULL;
    }
    soa_shared_t *s = mmap(NULL, (size_t)st.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (s == MAP_FAILED) { perror("mmap"); return NULL; }
    if (s->magic != SOA_MAGIC || !__atomic_load_n(&s->ready, __ATOMIC_ACQUIRE)) {
        fprintf(stderr, "%s: instance not ready\n", name);
        munmap(s, (size_t)st.st_size);
        return NULL;
    }
    return s;
}

void soa_detach(soa_shared_t *s) { if (s) munmap(s, seg_size(s->capacity)); }

int soa_destroy(const char *name) { return shm_unlink(name); }
