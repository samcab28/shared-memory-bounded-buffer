#define _POSIX_C_SOURCE 200809L
#include "soa.h"
#include <stdio.h>

/* Lower bound of a histogram bucket (inverse of hist_idx in buffer.c) plus half a bucket width. */
static double bucket_mid(unsigned i)
{
    if (i < 64) return i;
    unsigned e = (i - 64u) / 64u + 6u, sub = (i - 64u) % 64u;
    double lo = (double)((64ull + sub) << (e - 6u)), w = (double)(1ull << (e - 6u));
    return lo + w / 2;
}

static double percentile_ns(const soa_shared_t *s, double q)
{
    if (!s->lat_count) return 0;
    uint64_t rank = (uint64_t)(q * (double)s->lat_count);
    if (rank < q * (double)s->lat_count) rank++; /* ceil */
    uint64_t cum = 0;
    for (unsigned i = 0; i < SOA_HIST_BUCKETS; i++)
        if ((cum += s->hist[i]) >= rank) return bucket_mid(i);
    return 0;
}

void soa_metrics_write(FILE *o, const soa_shared_t *s, const soa_summary_t *sum)
{
    fprintf(o, "metric,value\n");
    fprintf(o, "accepted,%llu\nextracted,%llu\npending,%llu\n",
            (unsigned long long)sum->accepted, (unsigned long long)sum->extracted, (unsigned long long)sum->pending);
    fprintf(o, "close_duration_ns,%llu\n", (unsigned long long)sum->close_ns);
    /* Lifecycle audit. OPEN / CLOSING / CLOSED timestamps are captured
     * at state transitions; release time is taken after shm_unlink + munmap.
     * No additional work or file I/O occurs under the shared mutex. */
    fprintf(o, "state_open_ns,%llu\nstate_closing_ns,%llu\nstate_closed_ns,%llu\nresources_released_ns,%llu\n",
            (unsigned long long)sum->opened_ns, (unsigned long long)sum->closing_ns,
            (unsigned long long)sum->closed_ns, (unsigned long long)sum->resources_released_ns);
    fprintf(o, "accepted_at_closing,%llu\nextracted_at_closing,%llu\npending_at_closing,%llu\n"
               "producers_at_closing,%u\nconsumers_at_closing,%u\n",
            (unsigned long long)sum->accepted_at_closing,
            (unsigned long long)sum->extracted_at_closing,
            (unsigned long long)sum->pending_at_closing,
            sum->producers_at_closing, sum->consumers_at_closing);
    double span_s = s->last_extract_ns > s->first_op_ns ? (double)(s->last_extract_ns - s->first_op_ns) / 1e9 : 0;
    fprintf(o, "throughput_msgs_per_s,%.3f\n", span_s > 0 ? (double)sum->extracted / span_s : 0.0);
    fprintf(o, "latency_mean_ns,%.1f\nlatency_p95_ns,%.1f\n",
            s->lat_count ? (double)s->lat_sum_ns / (double)s->lat_count : 0.0, percentile_ns(s, 0.95));
    uint64_t wsp = 0, wda = 0, lk = 0;
    for (int r = 0; r < 2; r++)
        for (unsigned id = 1; id < SOA_MAX_ID; id++) {
            const soa_pstats_t *p = &s->pstats[r][id];
            if (!p->ops) continue;
            const char *role = r == SOA_PRODUCER ? "producer" : "consumer";
            fprintf(o, "%s_%u_%s_ns,%llu\n%s_%u_lock_ns,%llu\n", role, id,
                    r == SOA_PRODUCER ? "wait_space" : "wait_data", (unsigned long long)p->wait_ns,
                    role, id, (unsigned long long)p->lock_ns);
            if (r == SOA_PRODUCER) wsp += p->wait_ns; else wda += p->wait_ns;
            lk += p->lock_ns;
        }
    fprintf(o, "wait_space_total_ns,%llu\nwait_data_total_ns,%llu\nlock_total_ns,%llu\n",
            (unsigned long long)wsp, (unsigned long long)wda, (unsigned long long)lk);
    fprintf(o, "# throughput = extracted / (first worker operation -> last extraction), CLOCK_MONOTONIC\n"
               "# latency = extraction time - enqueue_time_ns, sampled under the mutex; p95 from a log-linear histogram (<=1.6%% error)\n"
               "# wait_* = time blocked in cond_wait (space for producers, data for consumers); includes mutex re-acquisition after wake-up,\n"
               "#   so it is not exclusively the wait for that cause. lock_* = mutex acquisition before operations (excludes cond_wait)\n"
               "# producer pauses and consumer simulated processing are not counted in any wait\n");
}
