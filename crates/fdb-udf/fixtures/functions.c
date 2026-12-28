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

/* V1 channel fixtures, invoked only in the confined worker. */
int64_t calls(const struct fdb_batch *b) {
    static int64_t count;
    int64_t *out = b->out;
    ++count;
    for (size_t i = 0; i < b->rows; ++i) out[i] = count;
    return FDB_OK;
}

int64_t bits(const struct fdb_batch *b) {
    const uint64_t *in = b->args[0];
    uint64_t *out = b->out;
    for (size_t i = 0; i < b->rows; ++i) out[i] = in[i];
    return FDB_OK;
}

/* Return deliberately invalid metadata within the allocated buffers. */
int64_t bad_bool(const struct fdb_batch *b) {
    const uint8_t *in = b->args[0];
    uint8_t *out = b->out;
    out[0] = 2;
    b->nulls[0] = in[0];
    return FDB_OK;
}

int64_t bad_offsets(const struct fdb_batch *b) {
    uint32_t *out = b->out;
    out[1] = (uint32_t)b->capacity + 1;
    return FDB_OK;
}

/* Stateful previous-value fixture for worker isolation tests (M3). */
int64_t prev_value(const struct fdb_batch *b) {
    static int64_t last = 0;
    const int64_t *in = b->args[0];
    int64_t *out = b->out;
    for (size_t i = 0; i < b->rows; ++i) {
        out[i] = last;
        last = in[i];
    }
    return FDB_OK;
}

/* Fails if x == forbidden, otherwise returns x (used by M3/M4 tests). */
int64_t reject_eq(const struct fdb_batch *b) {
    const int64_t *x = b->args[0];
    const int64_t *forbidden = b->args[1];
    int64_t *out = b->out;
    for (size_t i = 0; i < b->rows; ++i) {
        if (x[i] == forbidden[i]) return (int64_t)i;
        out[i] = x[i];
    }
    return FDB_OK;
}

/* Deterministic CPU work inside worker while host waits blocked on futex (N8b/M4). */
int64_t spin_work(const struct fdb_batch *b) {
    const int64_t *x = b->args[0];
    const int64_t *iters = b->args[1];
    int64_t *out = b->out;
    for (size_t i = 0; i < b->rows; ++i) {
        if (iters[i] < 0) return (int64_t)i;
        volatile uint64_t acc = (uint64_t)x[i] ^ 0x9e3779b97f4a7c15ULL;
        for (int64_t k = 0; k < iters[i]; ++k) {
            acc = acc * 6364136223846793005ULL + 1442695040888963407ULL;
        }
        (void)acc;
        out[i] = x[i];
    }
    return FDB_OK;
}

/* Crashes the worker with SIGSEGV when x == trigger, else returns x (M4). */
int64_t crash_if(const struct fdb_batch *b) {
    const int64_t *x = b->args[0];
    const int64_t *trigger = b->args[1];
    int64_t *out = b->out;
    for (size_t i = 0; i < b->rows; ++i) {
        if (x[i] == trigger[i]) {
            *(volatile int *)0 = 1;
        }
        out[i] = x[i];
    }
    return FDB_OK;
}

/* Hangs the worker indefinitely when x == trigger, else returns x (M4). */
int64_t hang_if(const struct fdb_batch *b) {
    const int64_t *x = b->args[0];
    const int64_t *trigger = b->args[1];
    int64_t *out = b->out;
    for (size_t i = 0; i < b->rows; ++i) {
        if (x[i] == trigger[i]) {
            volatile uint64_t spin = 1;
            while (spin) {
                spin ^= (spin << 13);
            }
        }
        out[i] = x[i];
    }
    return FDB_OK;
}

/* Writes an invalid boolean byte (2) when x == trigger, else returns x > 0 (M4). */
int64_t bad_bool_if(const struct fdb_batch *b) {
    const int64_t *x = b->args[0];
    const int64_t *trigger = b->args[1];
    uint8_t *out = b->out;
    for (size_t i = 0; i < b->rows; ++i) {
        if (x[i] == trigger[i]) {
            out[i] = 2;
        } else {
            out[i] = (uint8_t)(x[i] > 0);
        }
    }
    return FDB_OK;
}
