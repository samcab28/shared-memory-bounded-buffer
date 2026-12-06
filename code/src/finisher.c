#define _POSIX_C_SOURCE 200809L
#include "soa.h"
#include <getopt.h>
#include <stdio.h>
#include <string.h>

int main(int argc, char **argv)
{
    const char *name = NULL, *summary = NULL;
    static const struct option opts[] = { {"name", 1, 0, 'n'}, {"summary", 1, 0, 'u'},
        {"status", 0, 0, 't'}, {"unlink", 0, 0, 'k'}, {0} };
    int status = 0, unlink_only = 0;
    int c;
    while ((c = getopt_long(argc, argv, "", opts, NULL)) != -1) {
        if (c == 'n') name = optarg;
        else if (c == 'u') summary = optarg;
        else if (c == 't') status = 1;
        else if (c == 'k') unlink_only = 1;
        else return 2;
    }
    if (!soa_valid_name(name)) { fprintf(stderr, "finisher: invalid or missing --name\n"); return 2; }
    if (unlink_only) return soa_destroy(name) ? 1 : 0; /* dev/test cleanup of a stale instance; not a close */
    FILE *out = NULL;
    if (summary && !(out = fopen(summary, "w"))) { perror("finisher: --summary"); return 1; }

    soa_shared_t *s = soa_attach(name);
    if (!s) { if (out) fclose(out); return 1; }
    if (status) {
        soa_status_t st;
        soa_status(s, &st);
        printf("state=%u count=%u accepted=%llu extracted=%llu producers=%u consumers=%u\n", st.state, st.count,
               (unsigned long long)st.accepted, (unsigned long long)st.extracted, st.active_producers, st.active_consumers);
        soa_detach(s);
        return 0;
    }
    soa_summary_t sum;
    const char *err;
    if (soa_close(s, &sum, &err)) {
        fprintf(stderr, "finisher: %s\n", err);
        soa_detach(s);
        if (out) fclose(out);
        return 1;
    }
    /* No registered participants remain after soa_close. Preserve only the
     * immutable statistics needed by soa_metrics_write, not the pthread
     * synchronization objects or the flexible message array. */
    soa_shared_t snapshot = {0};
    snapshot.first_op_ns = s->first_op_ns;
    snapshot.last_extract_ns = s->last_extract_ns;
    snapshot.lat_sum_ns = s->lat_sum_ns;
    snapshot.lat_count = s->lat_count;
    memcpy(snapshot.pstats, s->pstats, sizeof snapshot.pstats);
    memcpy(snapshot.hist, s->hist, sizeof snapshot.hist);
    const uint64_t closing_start_ns = s->closing_start_ns;

    /* Remove the POSIX name before dropping our last mapping. The kernel
     * reclaims the backing object when its last mapping/reference is gone. */
    int rc = soa_destroy(name) ? 1 : 0;
    if (rc) perror("finisher: shm_unlink");
    soa_detach(s);

    /* Duration is measured through shm_unlink and munmap, NOT only the
     * logical transition to CLOSED. Both timestamps use CLOCK_MONOTONIC. */
    if (!rc) {
        uint64_t finished_ns = soa_now_ns();
        sum.resources_released_ns = finished_ns;
        sum.close_ns = finished_ns >= closing_start_ns
            ? finished_ns - closing_start_ns : 0;
        soa_metrics_write(out ? out : stdout, &snapshot, &sum);
    }
    if (out && fclose(out) != 0) {
        perror("finisher: fclose summary");
        rc = 1;
    }
    return rc;
}
