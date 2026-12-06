#define _POSIX_C_SOURCE 200809L
#include "soa.h"
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/* Protocol in docs/DESIGN.md. Every shared field is touched only with s->mutex held.
 * A failing lock/unlock/wait means the primitive is broken: nothing sane to do but abort. */
static void lock(soa_shared_t *s)   { if (pthread_mutex_lock(&s->mutex))   abort(); }
static void unlock(soa_shared_t *s) { if (pthread_mutex_unlock(&s->mutex)) abort(); }
static void cwait(pthread_cond_t *c, soa_shared_t *s) { if (pthread_cond_wait(c, &s->mutex)) abort(); }

int soa_register(soa_shared_t *s, enum soa_role r, uint32_t id, const char **err)
{
    uint8_t *used = r == SOA_PRODUCER ? s->producer_used : s->consumer_used;
    uint8_t *reg  = r == SOA_PRODUCER ? s->producer_registered : s->consumer_registered;
    uint32_t *act = r == SOA_PRODUCER ? &s->active_producers : &s->active_consumers;
    int rc = 0;
    lock(s);
    if (s->state != SOA_OPEN) { *err = "instance is closing/closed"; rc = -1; }
    else if (used[id])        { *err = "id already used in this instance"; rc = -1; }
    else { used[id] = reg[id] = 1; (*act)++; }
    unlock(s);
    return rc;
}

void soa_deregister(soa_shared_t *s, enum soa_role r, uint32_t id)
{
    lock(s);
    if (r == SOA_PRODUCER) { s->producer_registered[id] = 0; s->active_producers--; }
    else                   { s->consumer_registered[id] = 0; s->active_consumers--; }
    pthread_cond_broadcast(&s->lifecycle); /* finisher re-checks "anyone left?" */
    unlock(s);
}

/* Lock + account the acquisition time and the first-operation timestamp. */
static soa_pstats_t *lock_timed(soa_shared_t *s, enum soa_role r, uint32_t id)
{
    uint64_t t0 = soa_now_ns();
    lock(s);
    soa_pstats_t *ps = &s->pstats[r][id];
    ps->lock_ns += soa_now_ns() - t0;
    ps->ops++;
    if (!s->first_op_ns || t0 < s->first_op_ns) s->first_op_ns = t0;
    return ps;
}

int soa_push(soa_shared_t *s, uint32_t pid, uint64_t seq, soa_msg_t *out, uint32_t *occ)
{
    soa_pstats_t *ps = lock_timed(s, SOA_PRODUCER, pid);
    uint64_t w0 = 0;
    while (s->count == s->capacity && s->state == SOA_OPEN) {
        if (!w0) w0 = soa_now_ns();
        cwait(&s->not_full, s);
    }
    if (w0) ps->wait_ns += soa_now_ns() - w0;
    if (s->state != SOA_OPEN) { unlock(s); return 1; } /* cut-off: rejected, not accepted */
    soa_msg_t *m = &s->slots[s->tail];
    m->producer_id = pid;
    m->sequence = seq;
    m->enqueue_seq = s->next_enqueue_seq++;
    m->enqueue_time_ns = soa_now_ns();
    soa_fill_payload(m->payload, pid, seq);
    s->tail = (s->tail + 1) % s->capacity;
    s->count++;
    s->accepted++;
    *out = *m;
    *occ = s->count;
    pthread_cond_signal(&s->not_empty);
    unlock(s);
    return 0;
}

/* Log-linear histogram bucket for a latency in ns. */
static unsigned hist_idx(uint64_t v)
{
    if (v < 64) return (unsigned)v;
    unsigned e = 63u - (unsigned)__builtin_clzll(v);            /* floor(log2 v) >= 6 */
    return 64u + (e - 6u) * 64u + (unsigned)((v >> (e - 6u)) & 63u);
}

int soa_pop(soa_shared_t *s, uint32_t cid, soa_msg_t *out, uint64_t *dequeue_seq, uint32_t *occ)
{
    soa_pstats_t *ps = lock_timed(s, SOA_CONSUMER, cid);
    uint64_t w0 = 0;
    while (s->count == 0 && s->state == SOA_OPEN) {
        if (!w0) w0 = soa_now_ns();
        cwait(&s->not_empty, s);
    }
    if (w0) ps->wait_ns += soa_now_ns() - w0;
    if (s->count == 0) { unlock(s); return 1; } /* not OPEN and empty: nothing can arrive anymore */
    *out = s->slots[s->head];
    s->head = (s->head + 1) % s->capacity;
    s->count--;
    s->extracted++;
    *dequeue_seq = s->next_dequeue_seq++;
    uint64_t now = soa_now_ns(), lat = now > out->enqueue_time_ns ? now - out->enqueue_time_ns : 0;
    s->last_extract_ns = now;
    s->lat_sum_ns += lat;
    s->lat_count++;
    s->hist[hist_idx(lat)]++;
    *occ = s->count;
    pthread_cond_signal(&s->not_full);
    unlock(s);
    return 0;
}

/* Wait on pause_cv (releases the mutex) so close can cut the pause short without polling.
 * timedwait takes an absolute CLOCK_REALTIME deadline (portable; only the pause is affected by clock jumps). */
int soa_pause(soa_shared_t *s, double ms)
{
    if (ms <= 0) return 0;
    struct timespec dl;
    clock_gettime(CLOCK_REALTIME, &dl);
    uint64_t ns = (uint64_t)dl.tv_nsec + (uint64_t)(ms * 1e6);
    dl.tv_sec += (time_t)(ns / 1000000000ull);
    dl.tv_nsec = (long)(ns % 1000000000ull);
    int closed;
    lock(s);
    while (s->state == SOA_OPEN) {
        int e = pthread_cond_timedwait(&s->pause_cv, &s->mutex, &dl);
        if (e == ETIMEDOUT) break;
        if (e) abort();
    }
    closed = s->state != SOA_OPEN;
    unlock(s);
    return closed;
}

int soa_close(soa_shared_t *s, soa_summary_t *sum, const char **err)
{
    lock(s);
    if (s->closer_present) { *err = "another finisher is already closing this instance"; unlock(s); return -1; }
    int nobody_to_drain = s->active_producers == 0 && s->count == 0;
    if (s->active_consumers == 0 && !nobody_to_drain) {
        *err = "no registered consumer: start one and retry (instance stays OPEN)";
        unlock(s);
        return -1;
    }
    s->closer_present = 1;
    s->state = SOA_CLOSING; /* the cut-off point: every push after this sees != OPEN */
    s->closing_start_ns = soa_now_ns();
    sum->opened_ns = s->opened_ns;
    sum->closing_ns = s->closing_start_ns;
    sum->accepted_at_closing = s->accepted;
    sum->extracted_at_closing = s->extracted;
    sum->pending_at_closing = s->count;
    sum->producers_at_closing = s->active_producers;
    sum->consumers_at_closing = s->active_consumers;
    sum->resources_released_ns = 0; /* filled by the actual finisher */
    pthread_cond_broadcast(&s->not_full);
    pthread_cond_broadcast(&s->not_empty);
    pthread_cond_broadcast(&s->pause_cv);
    /* Consumers drain and leave; producers leave on rejection. New registrations are refused. */
    while (s->active_producers + s->active_consumers > 0) cwait(&s->lifecycle, s);
    s->state = SOA_CLOSED;
    sum->closed_ns = soa_now_ns();
    sum->accepted = s->accepted;
    sum->extracted = s->extracted;
    sum->pending = s->count;
    sum->close_ns = soa_now_ns() - s->closing_start_ns;
    unlock(s);
    return 0;
}

void soa_status(soa_shared_t *s, soa_status_t *st)
{
    lock(s);
    st->state = s->state; st->count = s->count;
    st->active_producers = s->active_producers; st->active_consumers = s->active_consumers;
    st->accepted = s->accepted; st->extracted = s->extracted;
    unlock(s);
}
