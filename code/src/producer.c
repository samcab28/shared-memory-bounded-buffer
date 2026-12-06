#define _POSIX_C_SOURCE 200809L
#include "soa.h"
#include <getopt.h>
#include <stdio.h>

int main(int argc, char **argv)
{
    const char *name = NULL, *idstr = NULL, *meanstr = "0", *seedstr = NULL, *msgstr = NULL, *logp = NULL;
    static const struct option opts[] = { {"name", 1, 0, 'n'}, {"id", 1, 0, 'i'}, {"mean-ms", 1, 0, 'm'},
        {"seed", 1, 0, 's'}, {"messages", 1, 0, 'q'}, {"log", 1, 0, 'l'}, {0} };
    int c;
    while ((c = getopt_long(argc, argv, "", opts, NULL)) != -1) {
        switch (c) {
        case 'n': name = optarg; break;
        case 'i': idstr = optarg; break;
        case 'm': meanstr = optarg; break;
        case 's': seedstr = optarg; break;
        case 'q': msgstr = optarg; break;
        case 'l': logp = optarg; break;
        default: return 2;
        }
    }
    uint64_t id, seed, quota = UINT64_MAX;
    double mean;
    if (!soa_valid_name(name)) { fprintf(stderr, "producer: invalid or missing --name\n"); return 2; }
    if (soa_parse_uint(idstr, 1, SOA_MAX_ID - 1, &id)) { fprintf(stderr, "producer: --id must be in 1..%u\n", SOA_MAX_ID - 1); return 2; }
    if (soa_parse_mean_ms(meanstr, &mean)) { fprintf(stderr, "producer: --mean-ms must be a number in 0..1000\n"); return 2; }
    if (seedstr ? soa_parse_uint(seedstr, 0, UINT64_MAX, &seed) : (seed = id, 0)) { fprintf(stderr, "producer: bad --seed\n"); return 2; }
    if (msgstr && soa_parse_uint(msgstr, 1, UINT32_MAX, &quota)) { fprintf(stderr, "producer: --messages must be a positive integer\n"); return 2; }

    soa_log_t lg;
    soa_shared_t *s = soa_attach(name);
    if (!s) return 1;
    const char *err;
    if (soa_register(s, SOA_PRODUCER, (uint32_t)id, &err)) {
        fprintf(stderr, "producer %u: %s\n", (unsigned)id, err);
        soa_detach(s);
        return 1;
    }
    if (soa_log_open(&lg, logp, "producer", (uint32_t)id, name)) { /* log failure: leave cleanly */
        soa_deregister(s, SOA_PRODUCER, (uint32_t)id);
        soa_detach(s);
        return 1;
    }
    soa_log_ev(&lg, "register", soa_now_ns(), (uint32_t)id, 0, 0, 0, 0);
    soa_rng_seed(seed);

    uint64_t sent = 0;
    for (uint64_t seq = 1; seq <= quota; seq++) {
        if (soa_pause(s, soa_rng_exp_ms(mean))) break; /* close requested during pause */
        soa_msg_t m;
        uint32_t occ;
        if (soa_push(s, (uint32_t)id, seq, &m, &occ)) break; /* rejected by close */
        soa_log_ev(&lg, "insert", m.enqueue_time_ns, m.producer_id, m.sequence, m.enqueue_seq, 0, occ);
        sent++;
    }
    soa_log_ev(&lg, "deregister", soa_now_ns(), (uint32_t)id, 0, 0, 0, 0);
    soa_deregister(s, SOA_PRODUCER, (uint32_t)id);
    soa_detach(s);
    soa_log_close(&lg);
    fprintf(stderr, "producer %u: %llu messages accepted\n", (unsigned)id, (unsigned long long)sent);
    return 0;
}
