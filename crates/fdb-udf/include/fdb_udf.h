#ifndef FDB_UDF_H
#define FDB_UDF_H

#include <stddef.h>
#include <stdint.h>

/* V1, Linux x86-64, little endian, System V C ABI. Only the worker builds
 * this descriptor. No address crosses the process boundary.
 *
 * The registered export (default: SQL function name) has type fdb_function.
 * One call sees 0..512 packed rows, with no NULL input. Buffers live only
 * during the call. Inputs are read-only, outputs are writable, initially
 * zero and disjoint from one another and the inputs. All used pointers are
 * non-NULL and naturally aligned even for empty buffers. Unused pointers
 * are NULL.
 *
 * Each fixed column takes one pointer to rows consecutive values:
 * BOOL uint8_t (0 or 1), INT int32_t, BIGINT and TIMESTAMP (microseconds)
 * int64_t, UINT64 uint64_t, REAL float, DOUBLE double.
 * TEXT (UTF-8) and BYTES take two pointers: rows + 1 uint32_t offsets,
 * followed by the byte base. Offsets start at zero and never decrease.
 * Row i is [offsets[i], offsets[i+1]), without a terminator. The final
 * offset is the byte length. Input payloads together and the output
 * payload separately are limited to FDB_MAX_BYTES. Metadata is extra.
 *
 * For variable results out holds offsets and out_bytes holds the payload.
 * Stay within capacity. Repeat the previous offset for a NULL. For fixed
 * results out holds values, out_bytes is NULL and capacity is zero.
 * Set nulls[i] to 1 for NULL, otherwise leave it 0.
 *
 * Return FDB_OK or the zero-based failing row, including the first row
 * that would exceed capacity. Failure discards the entire result. No
 * automatic retry to obtain a larger buffer.
 */
#define FDB_MAX_ROWS 512
#define FDB_MAX_ENTRIES 8
#define FDB_MAX_BYTES (4u * 1024u * 1024u)
#define FDB_OK (-INT64_C(1))

struct fdb_batch {
    size_t rows;
    const void *args[FDB_MAX_ENTRIES];
    void *out;
    uint8_t *nulls;
    uint8_t *out_bytes;
    size_t capacity;
};

typedef int64_t fdb_function(const struct fdb_batch *batch);

/* Optional reserved export, called once after confinement before the first
 * call. The worker supplies a private writable arena valid for its lifetime.
 * Use it as scratch, resetting allocation at each entry. No retained
 * allocations, concurrent calls, reentry or calls to other exports. */
void fdb_udf_init(void *scratch, size_t length);

_Static_assert(sizeof(struct fdb_batch) == 104, "size");
_Static_assert(_Alignof(struct fdb_batch) == 8, "alignment");
_Static_assert(offsetof(struct fdb_batch, rows) == 0, "rows");
_Static_assert(offsetof(struct fdb_batch, args) == 8, "args");
_Static_assert(offsetof(struct fdb_batch, out) == 72, "out");
_Static_assert(offsetof(struct fdb_batch, nulls) == 80, "nulls");
_Static_assert(offsetof(struct fdb_batch, out_bytes) == 88, "out_bytes");
_Static_assert(offsetof(struct fdb_batch, capacity) == 96, "capacity");

#endif
