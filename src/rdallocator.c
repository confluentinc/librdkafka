/*
 * librdkafka - Apache Kafka C library
 *
 * Copyright (c) 2021, Magnus Edenhill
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

#include "rd.h"
#include "rdatomic.h"
#include "rdkafka.h"

static void *rd_default_malloc(size_t sz, void *opaque) {
        void *p = malloc(sz);
        rd_assert(p);
        return p;
}

static void *rd_default_calloc(size_t n, size_t sz, void *opaque) {
        void *p = calloc(n, sz);
        rd_assert(p);
        return p;
}

static void *rd_default_realloc(void *ptr, size_t sz, void *opaque) {
        void *p = realloc(ptr, sz);
        rd_assert(p);
        return p;
}

static void rd_default_free(void *ptr, void *opaque) {
        free(ptr);
}

static char *rd_default_strdup(const char *s, void *opaque) {
#ifndef _WIN32
        char *n = strdup(s);
#else
        char *n = _strdup(s);
#endif
        rd_assert(n);
        return n;
}

static char *rd_default_strndup(const char *s, size_t len, void *opaque) {
#if HAVE_STRNDUP
        char *n = strndup(s, len);
        rd_assert(n);
#else
        char *n = (char *)rd_malloc(len + 1);
        rd_assert(n);
        memcpy(n, s, len);
        n[len] = '\0';
#endif
        return n;
}

struct rd_allocator _rd_allocator = {rd_default_malloc,
                                     rd_default_calloc,
                                     rd_default_realloc,
                                     rd_default_strdup,
                                     rd_default_strndup,
                                     rd_default_free,
                                     NULL};

enum {
        RD_ALLOCATOR_DEFAULT_OPEN,
        RD_ALLOCATOR_CUSTOM_OPEN,
        RD_ALLOCATOR_DEFAULT_FROZEN,
        RD_ALLOCATOR_CUSTOM_FROZEN
};

static once_flag rd_allocator_state_once = ONCE_FLAG_INIT;
static rd_atomic32_t rd_allocator_state;
static mtx_t rd_allocator_state_lock;

static void rd_allocator_state_init(void) {
        int r;

        rd_atomic32_init(&rd_allocator_state, RD_ALLOCATOR_DEFAULT_OPEN);
        r = mtx_init(&rd_allocator_state_lock, mtx_plain);
        rd_assert(r == thrd_success);
}

static void rd_allocator_state_ensure(void) {
        call_once(&rd_allocator_state_once, rd_allocator_state_init);
}

static int32_t rd_allocator_state_get(void) {
        /* rd_atomic32_get() is a plain load on Windows. */
        return rd_atomic32_add(&rd_allocator_state, 0);
}

void rd_allocator_mark_used(void) {
        int32_t state;

        rd_allocator_state_ensure();
        state = rd_allocator_state_get();
        if (state == RD_ALLOCATOR_DEFAULT_FROZEN ||
            state == RD_ALLOCATOR_CUSTOM_FROZEN)
                return;

        mtx_lock(&rd_allocator_state_lock);
        state = rd_allocator_state_get();
        if (state == RD_ALLOCATOR_DEFAULT_OPEN)
                rd_atomic32_set(&rd_allocator_state,
                                RD_ALLOCATOR_DEFAULT_FROZEN);
        else if (state == RD_ALLOCATOR_CUSTOM_OPEN)
                rd_atomic32_set(&rd_allocator_state,
                                RD_ALLOCATOR_CUSTOM_FROZEN);
        mtx_unlock(&rd_allocator_state_lock);
}

rd_kafka_resp_err_t
rd_kafka_set_allocator(rd_kafka_malloc_cb_t f_malloc,
                       rd_kafka_calloc_cb_t f_calloc,
                       rd_kafka_realloc_cb_t f_realloc,
                       rd_kafka_strdup_cb_t f_strdup,
                       rd_kafka_strndup_cb_t f_strndup,
                       rd_kafka_free_cb_t f_free,
                       void *opaque) {
        if (!f_malloc || !f_calloc || !f_realloc || !f_strdup || !f_strndup ||
            !f_free)
                return RD_KAFKA_RESP_ERR__INVALID_ARG;

        rd_allocator_state_ensure();
        mtx_lock(&rd_allocator_state_lock);
        if (rd_allocator_state_get() != RD_ALLOCATOR_DEFAULT_OPEN) {
                mtx_unlock(&rd_allocator_state_lock);
                return RD_KAFKA_RESP_ERR__STATE;
        }

        _rd_allocator._malloc  = f_malloc;
        _rd_allocator._calloc  = f_calloc;
        _rd_allocator._realloc = f_realloc;
        _rd_allocator._strdup  = f_strdup;
        _rd_allocator._strndup = f_strndup;
        _rd_allocator._free    = f_free;
        _rd_allocator.opaque   = opaque;
        rd_atomic32_set(&rd_allocator_state, RD_ALLOCATOR_CUSTOM_OPEN);
        mtx_unlock(&rd_allocator_state_lock);
        return RD_KAFKA_RESP_ERR_NO_ERROR;
}
