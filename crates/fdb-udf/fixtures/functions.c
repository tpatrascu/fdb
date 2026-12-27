#include "fdb_udf.h"

int64_t positive(const struct fdb_batch *b) {
    const int64_t *in = b->args[0];
    int64_t *out = b->out;
    for (size_t i = 0; i < b->rows; ++i) {
        if (in[i] < 0) return (int64_t)i;
        if (in[i] == 0) b->nulls[i] = 1;
        else out[i] = in[i];
    }
    return FDB_OK;
}

/* Works for both TEXT and BYTES. */
int64_t echo(const struct fdb_batch *b) {
    const uint32_t *offsets = b->args[0];
    const uint8_t *bytes = b->args[1];
    uint32_t *out = b->out;
    for (size_t i = 0; i < b->rows; ++i) {
        if (offsets[i + 1] > b->capacity) return (int64_t)i;
        for (size_t j = offsets[i]; j < offsets[i + 1]; ++j)
            b->out_bytes[j] = bytes[j];
        out[i + 1] = offsets[i + 1];
    }
    return FDB_OK;
}
