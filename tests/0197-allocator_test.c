/*
 * librdkafka - The Apache Kafka C library
 *
 * Copyright (c) 2026, Confluent Inc.
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 * 1. Redistributions of source code must retain the above copyright notice,
 *    this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright notice,
 *    this list of conditions and the following disclaimer in the documentation
 *    and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */

#include "test.h"
#include "rdatomic.h"

typedef struct allocator_stats_s {
        rd_atomic32_t malloc_calls;
        rd_atomic32_t calloc_calls;
        rd_atomic32_t realloc_calls;
        rd_atomic32_t strdup_calls;
        rd_atomic32_t strndup_calls;
        rd_atomic32_t free_calls;
        rd_atomic32_t opaque_mismatch;
} allocator_stats_t;

static allocator_stats_t stats;
static allocator_stats_t *expected_opaque;

static void allocator_stats_init(void) {
        rd_atomic32_init(&stats.malloc_calls, 0);
        rd_atomic32_init(&stats.calloc_calls, 0);
        rd_atomic32_init(&stats.realloc_calls, 0);
        rd_atomic32_init(&stats.strdup_calls, 0);
        rd_atomic32_init(&stats.strndup_calls, 0);
        rd_atomic32_init(&stats.free_calls, 0);
        rd_atomic32_init(&stats.opaque_mismatch, 0);
}

static void allocator_stats_reset(void) {
        rd_atomic32_set(&stats.malloc_calls, 0);
        rd_atomic32_set(&stats.calloc_calls, 0);
        rd_atomic32_set(&stats.realloc_calls, 0);
        rd_atomic32_set(&stats.strdup_calls, 0);
        rd_atomic32_set(&stats.strndup_calls, 0);
        rd_atomic32_set(&stats.free_calls, 0);
        rd_atomic32_set(&stats.opaque_mismatch, 0);
}

static int32_t allocator_stats_get(rd_atomic32_t *counter) {
        return rd_atomic32_add(counter, 0);
}

static allocator_stats_t *allocator_stats(void *opaque) {
        if (opaque != expected_opaque) {
                rd_atomic32_add(&expected_opaque->opaque_mismatch, 1);
                return expected_opaque;
        }
        return (allocator_stats_t *)opaque;
}

static void *allocator_malloc(size_t size, void *opaque) {
        rd_atomic32_add(&allocator_stats(opaque)->malloc_calls, 1);
        return malloc(size);
}

static void *allocator_calloc(size_t num, size_t size, void *opaque) {
        rd_atomic32_add(&allocator_stats(opaque)->calloc_calls, 1);
        return calloc(num, size);
}

static void *allocator_realloc(void *ptr, size_t size, void *opaque) {
        rd_atomic32_add(&allocator_stats(opaque)->realloc_calls, 1);
        return realloc(ptr, size);
}

static char *allocator_strdup(const char *str, void *opaque) {
        allocator_stats_t *stats = allocator_stats(opaque);
        size_t size             = strlen(str) + 1;
        char *copy;

        rd_atomic32_add(&stats->strdup_calls, 1);
        copy = allocator_malloc(size, opaque);
        if (copy)
                memcpy(copy, str, size);
        return copy;
}

static char *allocator_strndup(const char *str, size_t len, void *opaque) {
        allocator_stats_t *stats = allocator_stats(opaque);
        size_t copy_len          = 0;
        char *copy;

        while (copy_len < len && str[copy_len])
                copy_len++;

        rd_atomic32_add(&stats->strndup_calls, 1);
        copy = allocator_malloc(copy_len + 1, opaque);
        if (copy) {
                memcpy(copy, str, copy_len);
                copy[copy_len] = '\0';
        }
        return copy;
}

static void allocator_free(void *ptr, void *opaque) {
        rd_atomic32_add(&allocator_stats(opaque)->free_calls, 1);
        free(ptr);
}

rd_kafka_resp_err_t test_0197_allocator_setup(void) {
        allocator_stats_init();
        expected_opaque = &stats;
        return rd_kafka_set_allocator(
            allocator_malloc, allocator_calloc, allocator_realloc,
            allocator_strdup, allocator_strndup, allocator_free, &stats);
}

int main_0197_allocator_test(int argc, char **argv) {
        rd_kafka_resp_err_t err;
        char *str, *strndup;
        void *ptr, *calloc_ptr;

        (void)argc;
        (void)argv;

        if (getenv("TEST_ALLOCATOR_LATE_SET")) {
                allocator_stats_init();
                expected_opaque = &stats;
                ptr = rd_malloc(8);
                rd_free(ptr);
                err = rd_kafka_set_allocator(
                    allocator_malloc, allocator_calloc, allocator_realloc,
                    allocator_strdup, allocator_strndup, allocator_free,
                    &stats);
                TEST_ASSERT(err == RD_KAFKA_RESP_ERR__STATE,
                            "late allocator setup returned %s",
                            rd_kafka_err2str(err));
                return 0;
        }

        TEST_ASSERT(expected_opaque == &stats,
                    "allocator was not installed before test initialization");
        allocator_stats_reset();

        err = rd_kafka_set_allocator(NULL, allocator_calloc,
                                     allocator_realloc, allocator_strdup,
                                     allocator_strndup, allocator_free, &stats);
        TEST_ASSERT(err == RD_KAFKA_RESP_ERR__INVALID_ARG,
                    "NULL callback returned %s", rd_kafka_err2str(err));

        err = rd_kafka_set_allocator(
            allocator_malloc, allocator_calloc, allocator_realloc,
            allocator_strdup, allocator_strndup, allocator_free, &stats);
        TEST_ASSERT(err == RD_KAFKA_RESP_ERR__STATE,
                    "second allocator setup returned %s",
                    rd_kafka_err2str(err));

        ptr = rd_malloc(8);
        ptr = rd_realloc(ptr, 32);
        calloc_ptr = rd_calloc(2, sizeof(int));
        str = rd_strdup("allocator");
        strndup = rd_strndup("allocator", 5);

        TEST_ASSERT(ptr && calloc_ptr && str && strndup,
                    "custom allocation returned NULL");
        TEST_ASSERT(!strcmp(str, "allocator") && !strcmp(strndup, "alloc"),
                    "string callback returned bad data");

        rd_free(ptr);
        rd_free(calloc_ptr);
        rd_free(str);
        rd_free(strndup);

        TEST_ASSERT(allocator_stats_get(&stats.malloc_calls) > 0 &&
                        allocator_stats_get(&stats.calloc_calls) > 0 &&
                        allocator_stats_get(&stats.realloc_calls) > 0 &&
                        allocator_stats_get(&stats.strdup_calls) > 0 &&
                        allocator_stats_get(&stats.strndup_calls) > 0 &&
                        allocator_stats_get(&stats.free_calls) > 0,
                    "an allocator callback was not used");
        TEST_ASSERT(allocator_stats_get(&stats.opaque_mismatch) == 0,
                    "opaque was not passed to callbacks");

        return 0;
}
