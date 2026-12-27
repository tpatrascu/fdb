/* Standalone ABI test linked only to the two trusted source fixtures. */
#include "fdb_udf.h"
#include <assert.h>
#include <string.h>

extern fdb_function gross, scale, label, copy_bytes, checked, reserve, mixed, nonnegative;
extern fdb_function positive, echo;

int main(void) {
    uint8_t scratch[32];
    fdb_udf_init(scratch, sizeof scratch);
    uint8_t nulls[3] = {0};
    int64_t net[] = {100, 0, -1}, percent = 20, result[3] = {0};
    struct fdb_batch b = {
        .args = {net, &percent}, .out = result, .nulls = nulls,
    };
    assert(gross(&b) == FDB_OK && result[0] == 0);
    b.rows = 1;
    assert(gross(&b) == FDB_OK && result[0] == 120);
    b.args[1] = NULL;
    b.rows = 2;
    memset(result, 0, sizeof result);
    assert(positive(&b) == FDB_OK && result[0] == 100 && nulls[1] == 1);
    b.rows = 3;
    assert(positive(&b) == 2);

    double xs[] = {0.5, 2}, ys[] = {4, 3}, product[2] = {0};
    memset(nulls, 0, sizeof nulls);
    b = (struct fdb_batch){2, {xs, ys}, product, nulls, NULL, 0};
    assert(scale(&b) == FDB_OK && product[0] == 2 && product[1] == 6);

    int32_t values[] = {4, -1}, out[2] = {0};
    b = (struct fdb_batch){2, {values}, out, nulls, NULL, 0};
    assert(checked(&b) == 1);
    memset(out, 0, sizeof out);
    assert(nonnegative(&b) == FDB_OK && out[0] == 4 && nulls[1] == 1);
    values[1] = INT32_MIN;
    memset(out, 0, sizeof out);
    memset(nulls, 0, sizeof nulls);
    assert(nonnegative(&b) == 1);

    uint64_t sizes[] = {32, 1};
    uint8_t ok[2] = {0};
    b = (struct fdb_batch){2, {sizes}, ok, nulls, NULL, 0};
    for (int i = 0; i < 2; i++) {
        memset(ok, 0, sizeof ok);
        assert(reserve(&b) == FDB_OK && ok[0] == 1 && ok[1] == 0);
    }

    uint32_t offsets[] = {0, 0, 1, 3}, ends[4] = {0};
    uint8_t input[] = {'a', 0xc3, 0xa9}, keep[] = {1, 0, 1}, bytes[3] = {0};
    b = (struct fdb_batch){3, {offsets, input, keep}, ends, nulls, bytes, 2};
    assert(label(&b) == FDB_OK && nulls[0] == 0 && nulls[1] == 1 && nulls[2] == 0);
    assert(ends[0] == 0 && ends[1] == 0 && ends[2] == 0 && ends[3] == 2);
    assert(memcmp(bytes, input + 1, 2) == 0);
    memset(ends, 0, sizeof ends);
    memset(nulls, 0, sizeof nulls);
    b.capacity = 1;
    assert(label(&b) == 2);

    struct fdb_batch variable = b;
    float x[] = {2, 4, 6};
    int32_t n[] = {0, 1, 2};
    memset(result, 0, sizeof result);
    memset(nulls, 0, sizeof nulls);
    b = (struct fdb_batch){
        3, {n, offsets, input, x, offsets, input, net, keep}, result, nulls, NULL, 0
    };
    assert(mixed(&b) == FDB_OK && result[0] == 102 && nulls[1] == 1 && result[2] == 11);

    b = variable;
    input[1] = 0xff;
    b.args[2] = NULL;
    fdb_function *copies[] = {echo, copy_bytes};
    for (int i = 0; i < 2; i++) {
        memset(nulls, 0, sizeof nulls);
        memset(ends, 0, sizeof ends);
        memset(bytes, 0, sizeof bytes);
        b.capacity = sizeof bytes;
        assert(copies[i](&b) == FDB_OK);
        assert(memcmp(ends, offsets, sizeof ends) == 0);
        assert(memcmp(bytes, input, sizeof bytes) == 0);
        memset(ends, 0, sizeof ends);
        b.capacity = 2;
        assert(copies[i](&b) == 2);
    }
}
