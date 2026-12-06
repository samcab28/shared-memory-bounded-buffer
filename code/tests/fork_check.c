/* Logic check of buffer.c with fork()ed processes sharing one mapping (same virtual address).
 * Works on macOS too, where separately-attached process-shared condvars are unreliable.
 * Usage: fork_check <capacity> <P> <C> <msgs> [outdir]  (outdir: write p<i>.csv, c<i>.csv, sum.csv for scripts/verify.py)
 * exit 0 iff accepted==extracted==P*msgs, FIFO and payload ok. */
#define _POSIX_C_SOURCE 200809L
#include "soa.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

int main(int argc, char **argv)
{
    if (argc != 5 && argc != 6) return 2;
    const char *dir = argc == 6 ? argv[5] : NULL;
    char path[512];
    /* Dev-only knobs for scripts/run_experiment.sh MODE=fork: mean pauses (ms) and base seed. */
    const char *e;
    double pmean = 0, cmean = 0;
    uint64_t seed0 = 1;
    if ((e = getenv("FC_PMEAN"))) soa_parse_mean_ms(e, &pmean);
    if ((e = getenv("FC_CMEAN"))) soa_parse_mean_ms(e, &cmean);
    if ((e = getenv("FC_SEED"))) soa_parse_uint(e, 0, UINT64_MAX, &seed0);
    uint32_t cap = (uint32_t)atoi(argv[1]), P = (uint32_t)atoi(argv[2]), C = (uint32_t)atoi(argv[3]);
    uint64_t M = strtoull(argv[4], NULL, 10);
    char name[64];
    snprintf(name, sizeof name, "/soa_fc_%d", (int)getpid());
    soa_shared_t *s = soa_create(name, cap);
    if (!s) return 1;
    const char *err;
    for (uint32_t i = 1; i <= P; i++) if (!fork()) {
        soa_log_t lg;
        snprintf(path, sizeof path, "%s/p%u.csv", dir ? dir : "", i);
        if (soa_log_open(&lg, dir ? path : "none", "producer", i, name)) _exit(1);
        if (soa_register(s, SOA_PRODUCER, i, &err)) _exit(1);
        soa_log_ev(&lg, "register", soa_now_ns(), i, 0, 0, 0, 0);
        soa_rng_seed(seed0 + i);
        for (uint64_t q = 1; q <= M; q++) {
            soa_msg_t m; uint32_t o;
            if (soa_pause(s, soa_rng_exp_ms(pmean))) _exit(1);
            if (soa_push(s, i, q, &m, &o)) _exit(1);
            soa_log_ev(&lg, "insert", m.enqueue_time_ns, i, q, m.enqueue_seq, 0, o);
        }
        soa_log_ev(&lg, "deregister", soa_now_ns(), i, 0, 0, 0, 0);
        soa_deregister(s, SOA_PRODUCER, i);
        soa_log_close(&lg);
        _exit(0);
    }
    for (uint32_t i = 1; i <= C; i++) if (!fork()) {
        soa_log_t lg;
        snprintf(path, sizeof path, "%s/c%u.csv", dir ? dir : "", i);
        if (soa_log_open(&lg, dir ? path : "none", "consumer", i, name)) _exit(1);
        if (soa_register(s, SOA_CONSUMER, i, &err)) _exit(1);
        soa_log_ev(&lg, "register", soa_now_ns(), 0, 0, 0, 0, 0);
        soa_rng_seed(seed0 + 50 + i);
        soa_msg_t m; uint64_t d, last = 0, lastq[SOA_MAX_ID] = {0}; uint32_t o;
        while (!soa_pop(s, i, &m, &d, &o)) {
            soa_log_ev(&lg, "extract", soa_now_ns(), m.producer_id, m.sequence, m.enqueue_seq, d, o);
            if (!soa_check_payload(m.payload, m.producer_id, m.sequence)) _exit(3);
            if (m.enqueue_seq != d) _exit(4);               /* FIFO: dequeue order == enqueue order */
            (void)last; if (m.sequence <= lastq[m.producer_id]) _exit(5); /* per-producer order */
            lastq[m.producer_id] = m.sequence;
            soa_sleep_ms(soa_rng_exp_ms(cmean));
        }
        soa_log_ev(&lg, "deregister", soa_now_ns(), 0, 0, 0, 0, 0);
        soa_deregister(s, SOA_CONSUMER, i);
        soa_log_close(&lg);
        _exit(0);
    }
    int bad = 0, st;
    for (uint32_t i = 0; i < P; i++) { wait(&st); if (!WIFEXITED(st) || WEXITSTATUS(st)) { fprintf(stderr, "child failed: status 0x%x\n", st); bad = 1; } }
    /* Test harness only: consumers register asynchronously; a consumer that starts after the cut-off is
     * (correctly) refused, so wait until all C are registered before closing. */
    soa_summary_t sum;
    for (soa_status_t st;;) {
        soa_status(s, &st);
        if (st.active_consumers == C) break;
        struct timespec t = {0, 1000000};
        nanosleep(&t, NULL);
    }
    if (soa_close(s, &sum, &err)) bad = 1;
    for (uint32_t i = 0; i < C; i++) { wait(&st); if (!WIFEXITED(st) || WEXITSTATUS(st)) { fprintf(stderr, "child failed: status 0x%x\n", st); bad = 1; } }
    /* Match finisher semantics: retain statistics privately, release the
     * shared resource, then timestamp release and write the summary. */
    soa_shared_t snapshot = {0};
    snapshot.first_op_ns = s->first_op_ns;
    snapshot.last_extract_ns = s->last_extract_ns;
    snapshot.lat_sum_ns = s->lat_sum_ns;
    snapshot.lat_count = s->lat_count;
    memcpy(snapshot.pstats, s->pstats, sizeof snapshot.pstats);
    memcpy(snapshot.hist, s->hist, sizeof snapshot.hist);
    if (soa_destroy(name)) bad = 1;
    soa_detach(s);
    if (!bad) {
        sum.resources_released_ns = soa_now_ns();
        sum.close_ns = sum.resources_released_ns - sum.closing_ns;
    }
    if (dir && !bad) {
        snprintf(path, sizeof path, "%s/sum.csv", dir);
        FILE *o = fopen(path, "w");
        if (o) { soa_metrics_write(o, &snapshot, &sum); fclose(o); } else bad = 1;
    }
    printf("fork_check cap=%u P=%u C=%u M=%llu: accepted=%llu extracted=%llu pending=%llu %s\n", cap, P, C,
           (unsigned long long)M, (unsigned long long)sum.accepted, (unsigned long long)sum.extracted,
           (unsigned long long)sum.pending, bad ? "BAD" : "ok");
    return bad || sum.accepted != P * M || sum.extracted != sum.accepted || sum.pending;
}
