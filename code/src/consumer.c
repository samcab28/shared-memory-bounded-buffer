#define _POSIX_C_SOURCE 200809L
#include "soa.h"
#include <getopt.h>
#include <stdio.h>

int main(int argc, char **argv)
{
    const char *name = NULL, *idstr = NULL, *meanstr = "0", *seedstr = NULL, *logp = NULL;
    static const struct option opts[] = { {"name", 1, 0, 'n'}, {"id", 1, 0, 'i'}, {"mean-ms", 1, 0, 'm'},
        {"seed", 1, 0, 's'}, {"log", 1, 0, 'l'}, {0} };
    int c;
    while ((c = getopt_long(argc, argv, "", opts, NULL)) != -1) {
        switch (c) {
        case 'n': name = optarg; break;
        case 'i': idstr = optarg; break;
        case 'm': meanstr = optarg; break;
        case 's': seedstr = optarg; break;
        case 'l': logp = optarg; break;
        default: return 2;
        }
    }
    uint64_t id, seed;
    double mean;
    if (!soa_valid_name(name)) { fprintf(stderr, "consumer: invalid or missing --name\n"); return 2; }
    if (soa_parse_uint(idstr, 1, SOA_MAX_ID - 1, &id)) { fprintf(stderr, "consumer: --id must be in 1..%u\n", SOA_MAX_ID - 1); return 2; }
    if (soa_parse_mean_ms(meanstr, &mean)) { fprintf(stderr, "consumer: --mean-ms must be a number in 0..1000\n"); return 2; }
    if (seedstr ? soa_parse_uint(seedstr, 0, UINT64_MAX, &seed) : (seed = id, 0)) { fprintf(stderr, "consumer: bad --seed\n"); return 2; }

    soa_log_t lg;
    soa_shared_t *s = soa_attach(name);
    if (!s) return 1;
    const char *err;
    if (soa_register(s, SOA_CONSUMER, (uint32_t)id, &err)) {
        fprintf(stderr, "consumer %u: %s\n", (unsigned)id, err);
        soa_detach(s);
        return 1;
    }
    if (soa_log_open(&lg, logp, "consumer", (uint32_t)id, name)) { /* log failure: leave cleanly */
        soa_deregister(s, SOA_CONSUMER, (uint32_t)id);
        soa_detach(s);
        return 1;
    }
    soa_log_ev(&lg, "register", soa_now_ns(), 0, 0, 0, 0, 0);
    soa_rng_seed(seed);

    uint64_t got = 0, corrupt = 0;
    soa_msg_t m;
    uint64_t deq;
    uint32_t occ;
    while (!soa_pop(s, (uint32_t)id, &m, &deq, &occ)) {
        soa_log_ev(&lg, "extract", soa_now_ns(), m.producer_id, m.sequence, m.enqueue_seq, deq, occ);
        if (!soa_check_payload(m.payload, m.producer_id, m.sequence)) {
            corrupt++;
            soa_log_ev(&lg, "corrupt", soa_now_ns(), m.producer_id, m.sequence, m.enqueue_seq, deq, occ);
        }
        got++;
        soa_sleep_ms(soa_rng_exp_ms(mean)); /* simulated processing, outside the lock */
        soa_log_ev(&lg, "done", soa_now_ns(), m.producer_id, m.sequence, m.enqueue_seq, deq, occ);
    }
    soa_log_ev(&lg, "deregister", soa_now_ns(), 0, 0, 0, 0, 0);
    soa_deregister(s, SOA_CONSUMER, (uint32_t)id);
    soa_detach(s);
    soa_log_close(&lg);
    fprintf(stderr, "consumer %u: %llu messages extracted, %llu corrupt\n", (unsigned)id,
            (unsigned long long)got, (unsigned long long)corrupt);
    return corrupt ? 1 : 0;
}
