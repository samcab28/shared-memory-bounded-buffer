/* soa.h — shared definitions for the bounded-buffer system (Proyecto 2).
 * Layout lives in ONE shm segment per instance; only indexes/values inside,
 * never pointers (shared-memory layout rule). */
#ifndef SOA_H
#define SOA_H

#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stddef.h>

#define SOA_MAGIC         0x534f4132u /* "SOA2" */
#define SOA_MAX_CAPACITY  1024u
#define SOA_MAX_NAME      31u         /* macOS shm_open limit; also fine on Linux */
#define SOA_MAX_ID        64u         /* >= 32 workers per role; ids are 1..SOA_MAX_ID-1 */
#define SOA_PAYLOAD_SIZE  32u

enum soa_state { SOA_OPEN = 0, SOA_CLOSING = 1, SOA_CLOSED = 2 };

/* Fixed-size data message. payload = deterministic function of
 * (producer_id, sequence) so consumers/verifier can detect corruption. */
typedef struct {
    uint32_t producer_id;
    uint64_t sequence;        /* per-producer, starts at 1 */
    uint64_t enqueue_seq;     /* global, starts at 1, assigned under lock */
    uint64_t enqueue_time_ns; /* CLOCK_MONOTONIC */
    uint8_t  payload[SOA_PAYLOAD_SIZE];
} soa_msg_t;

#define SOA_HIST_BUCKETS 3776 /* log-linear: 64 exact buckets, then 64 per power of two (<=1.6% error) */

/* Per-process accumulators, written only under the mutex, read by the finisher after CLOSED. */
typedef struct {
    uint64_t wait_ns; /* time blocked in cond_wait for space (producer) / data (consumer);
                         includes re-acquiring the mutex after the wake-up, so it is NOT pure wait-for-cause */
    uint64_t lock_ns; /* time spent acquiring the mutex before operations (excludes cond_wait) */
    uint64_t ops;
} soa_pstats_t;

typedef struct {
    uint32_t magic;
    uint32_t ready;           /* written LAST with release; 0 = not published */
    uint32_t capacity;
    uint32_t state;           /* enum soa_state, protected by mutex */

    pthread_mutex_t mutex;    /* PROCESS_SHARED: guards everything below */
    pthread_cond_t  not_full; /* producers wait: count < capacity || state != OPEN */
    pthread_cond_t  not_empty;/* consumers wait: count > 0 || state != OPEN&&no producers */
    pthread_cond_t  lifecycle;/* finisher waits for participants to leave */
    pthread_cond_t  pause_cv; /* producer pauses wait here; broadcast on CLOSING */

    uint32_t head, tail, count;
    uint64_t next_enqueue_seq, next_dequeue_seq;
    uint64_t accepted, extracted;

    uint8_t  producer_registered[SOA_MAX_ID];
    uint8_t  consumer_registered[SOA_MAX_ID];
    uint8_t  producer_used[SOA_MAX_ID]; /* ids are unique for the whole instance life */
    uint8_t  consumer_used[SOA_MAX_ID];
    uint32_t active_producers, active_consumers;
    uint32_t closer_present;  /* only one finisher may drive the close */

    uint64_t opened_ns;        /* OPEN published, CLOCK_MONOTONIC */
    uint64_t closing_start_ns;

    /* metrics (see metrics.c) */
    soa_pstats_t pstats[2][SOA_MAX_ID]; /* [role][id] */
    uint64_t first_op_ns, last_extract_ns;
    uint64_t lat_sum_ns, lat_count;     /* latency = extract time - enqueue_time_ns, measured under the mutex */
    uint64_t hist[SOA_HIST_BUCKETS];

    soa_msg_t slots[];        /* capacity entries */
} soa_shared_t;

enum soa_role { SOA_PRODUCER = 0, SOA_CONSUMER = 1 };

/* ---- util.c ---- */
int      soa_parse_mean_ms(const char *s, double *out);   /* finite, 0..1000 */
void     soa_sleep_ms(double ms);                          /* private pause (consumer work) */
uint64_t soa_now_ns(void);
int      soa_parse_uint(const char *s, uint64_t min, uint64_t max, uint64_t *out);
int      soa_valid_name(const char *s);
void     soa_rng_seed(uint64_t seed);                 /* call once per process */
double   soa_rng_exp_ms(double mean_ms);              /* 0 if mean_ms == 0 */
void     soa_fill_payload(uint8_t *p, uint32_t pid, uint64_t seq);
int      soa_check_payload(const uint8_t *p, uint32_t pid, uint64_t seq);

/* ---- shm.c ---- */
soa_shared_t *soa_create(const char *name, uint32_t capacity); /* exclusive; NULL+msg on error */
soa_shared_t *soa_attach(const char *name);                    /* NULL+msg if absent/not ready */
void          soa_detach(soa_shared_t *s);
int           soa_destroy(const char *name);                   /* shm_unlink only */

/* ---- buffer.c (all take the shared mutex internally; see docs/DESIGN.md) ---- */
/* 0 ok; -1 rejected (*err says why: closing, duplicate id). */
int  soa_register(soa_shared_t *s, enum soa_role r, uint32_t id, const char **err);
void soa_deregister(soa_shared_t *s, enum soa_role r, uint32_t id);
/* Producer: blocks while full. 0 = accepted (*out has enqueue_seq/time), 1 = rejected by close. */
int  soa_push(soa_shared_t *s, uint32_t pid, uint64_t seq, soa_msg_t *out, uint32_t *occ);
/* Consumer: blocks while empty. 0 = got *out, 1 = closed and drained (no more data can arrive). */
int  soa_pop(soa_shared_t *s, uint32_t cid, soa_msg_t *out, uint64_t *dequeue_seq, uint32_t *occ);
/* Producer pause, interruptible by close. 0 = elapsed, 1 = close requested. */
int  soa_pause(soa_shared_t *s, double ms);
typedef struct {
    uint64_t accepted, extracted, pending, close_ns;
    /* Lifecycle audit: timestamps are CLOCK_MONOTONIC and snapshots taken
     * while holding the process-shared mutex. */
    uint64_t opened_ns, closing_ns, closed_ns, resources_released_ns;
    uint64_t accepted_at_closing, extracted_at_closing, pending_at_closing;
    uint32_t producers_at_closing, consumers_at_closing;
} soa_summary_t;
typedef struct { uint32_t state, count, active_producers, active_consumers; uint64_t accepted, extracted; } soa_status_t;
void soa_status(soa_shared_t *s, soa_status_t *st);   /* read-only snapshot (finisher --status) */
/* Finisher: full close protocol. Returns -1 (+*err) leaving the instance OPEN/untouched. */
int  soa_close(soa_shared_t *s, soa_summary_t *sum, const char **err);

/* ---- metrics.c ---- */
/* Writes the summary CSV ("metric,value"). Call after soa_close (state CLOSED, nobody mutating). */
void soa_metrics_write(FILE *o, const soa_shared_t *s, const soa_summary_t *sum);

/* ---- log.c ---- */
typedef struct { FILE *f; const char *role; uint32_t id; } soa_log_t;
/* path: NULL = default results/<role>_<instance>_<id>.csv (every participant ALWAYS gets its own CSV),
 * "none" = no log (to measure the logging cost), anything else = that file. */
int  soa_log_open(soa_log_t *l, const char *path, const char *role, uint32_t id, const char *instance);
void soa_log_ev(soa_log_t *l, const char *ev, uint64_t t_ns, uint32_t pid, uint64_t seq,
                uint64_t enq, uint64_t deq, uint32_t occ);
void soa_log_close(soa_log_t *l);

#endif
