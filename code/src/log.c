#define _POSIX_C_SOURCE 200809L
#include "soa.h"
#include <errno.h>
#include <string.h>
#include <sys/stat.h>

/* Per-process CSV. Written OUTSIDE the critical section from values captured under the lock.
 * Block-buffered stdio keeps the I/O cost off the hot path; flushed on close. */
int soa_log_open(soa_log_t *l, const char *path, const char *role, uint32_t id, const char *instance)
{
    char def[256];
    l->f = NULL; l->role = role; l->id = id;
    if (path && !strcmp(path, "none")) return 0;
    if (!path) {
        mkdir("results", 0777); /* EEXIST is fine; a real failure shows up in fopen below */
        snprintf(def, sizeof def, "results/%s_%s_%u.csv", role, instance + 1, id); /* instance + 1 skips the '/' */
        path = def;
    }
    l->f = fopen(path, "w");
    if (!l->f) { fprintf(stderr, "%s: cannot open log %s: %s\n", role, path, strerror(errno)); return -1; }
    fputs("role,id,event,t_ns,producer_id,sequence,enqueue_seq,dequeue_seq,occupancy\n", l->f);
    return 0;
}

void soa_log_ev(soa_log_t *l, const char *ev, uint64_t t_ns, uint32_t pid, uint64_t seq,
                uint64_t enq, uint64_t deq, uint32_t occ)
{
    if (!l->f) return;
    fprintf(l->f, "%s,%u,%s,%llu,%u,%llu,%llu,%llu,%u\n", l->role, l->id, ev,
            (unsigned long long)t_ns, pid, (unsigned long long)seq,
            (unsigned long long)enq, (unsigned long long)deq, occ);
}

void soa_log_close(soa_log_t *l) { if (l->f) { fclose(l->f); l->f = NULL; } }
