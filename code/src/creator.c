#define _POSIX_C_SOURCE 200809L
#include "soa.h"
#include <getopt.h>
#include <stdio.h>

int main(int argc, char **argv)
{
    const char *name = NULL, *capstr = NULL;
    static const struct option opts[] = { {"name", 1, 0, 'n'}, {"capacity", 1, 0, 'c'}, {0} };
    int c;
    while ((c = getopt_long(argc, argv, "", opts, NULL)) != -1) {
        if (c == 'n') name = optarg;
        else if (c == 'c') capstr = optarg;
        else return 2;
    }
    uint64_t cap;
    if (!soa_valid_name(name)) { fprintf(stderr, "creator: invalid or missing --name\n"); return 2; }
    if (soa_parse_uint(capstr, 1, SOA_MAX_CAPACITY, &cap)) {
        fprintf(stderr, "creator: --capacity must be an integer in 1..%u\n", SOA_MAX_CAPACITY);
        return 2;
    }
    soa_shared_t *s = soa_create(name, (uint32_t)cap);
    if (!s) return 1;
    soa_detach(s); /* segment stays alive by name until the finisher unlinks it */
    printf("creator: %s ready (capacity %u)\n", name, (unsigned)cap);
    return 0;
}
