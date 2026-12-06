#define _POSIX_C_SOURCE 200809L
#include "soa.h"
#include <errno.h>
#include <math.h>
#include <ctype.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

uint64_t soa_now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

/* Strict decimal parse: rejects empty, signs, trailing junk, overflow, range. */
int soa_parse_uint(const char *s, uint64_t min, uint64_t max, uint64_t *out)
{
    if (!s || !*s || *s < '0' || *s > '9') return -1;
    char *end;
    errno = 0;
    unsigned long long v = strtoull(s, &end, 10);
    if (errno || *end || v < min || v > max) return -1;
    *out = v;
    return 0;
}

int soa_parse_mean_ms(const char *s, double *out)
{
    if (!s || !*s) return -1;
    char *end;
    errno = 0;
    double v = strtod(s, &end);
    if (errno || *end || !isfinite(v) || v < 0 || v > 1000) return -1;
    *out = v;
    return 0;
}

void soa_sleep_ms(double ms)
{
    if (ms <= 0) return;
    struct timespec ts = { (time_t)(ms / 1000), (long)((ms - 1000 * (time_t)(ms / 1000)) * 1e6) };
    while (nanosleep(&ts, &ts) < 0 && errno == EINTR) {}
}

/* "/name": '/' + 1..30 chars of [A-Za-z0-9_.-] */
int soa_valid_name(const char *s)
{
    if (!s || s[0] != '/') return 0;
    size_t n = strlen(s);
    if (n < 2 || n > SOA_MAX_NAME) return 0;
    for (size_t i = 1; i < n; i++) {
        char c = s[i];
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
              (c >= '0' && c <= '9') || c == '_' || c == '.' || c == '-'))
            return 0;
    }
    return 1;
}

/* Generator: xorshift64* (private per process, seeded once). */
static uint64_t rng_state = 88172645463325252ull;

void soa_rng_seed(uint64_t seed) { rng_state = seed ? seed : 88172645463325252ull; }

static double rng_unif(void) /* [0,1) */
{
    rng_state ^= rng_state >> 12; rng_state ^= rng_state << 25; rng_state ^= rng_state >> 27;
    return (double)((rng_state * 2685821657736338717ull) >> 11) / 9007199254740992.0;
}

/* Exponential with the given mean; 1-u is in (0,1] so log(0) never happens. */
double soa_rng_exp_ms(double mean_ms)
{
    return mean_ms > 0 ? -mean_ms * log(1.0 - rng_unif()) : 0.0;
}

/* Payload: byte i = (producer_id*31 + sequence*17 + i*7) & 0xff. */
void soa_fill_payload(uint8_t *p, uint32_t pid, uint64_t seq)
{
    for (unsigned i = 0; i < SOA_PAYLOAD_SIZE; i++)
        p[i] = (uint8_t)(pid * 31u + seq * 17u + i * 7u);
}

int soa_check_payload(const uint8_t *p, uint32_t pid, uint64_t seq)
{
    uint8_t ref[SOA_PAYLOAD_SIZE];
    soa_fill_payload(ref, pid, seq);
    return memcmp(p, ref, sizeof ref) == 0;
}
