/*
 * librdkafka - Apache Kafka C library
 *
 * Copyright (c) 2025, Confluent Inc.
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

/**
 * @name Unit tests for Share Consumer MessageSet error handling
 * @{
 *
 * Tests cover per-offset error handling for:
 *   - CRC errors → REJECT ack_type
 *   - Decompression errors → RELEASE ack_type
 *   - Unsupported MagicByte → REJECT ack_type
 *
 * These tests craft binary MessageSet v2 buffers with intentional corruption
 * and verify that the msgset reader creates one error op per offset with
 * correct ack_types for share consumers.
 */

#include "rd.h"
#include "rdunittest.h"
#include "rdkafka_int.h"
#include "rdkafka_queue.h"
#include "rdkafka_partition.h"
#include "rdkafka_share_acknowledgement.h"
#include "rdkafka_buf.h"
#include "rdkafka_msgset.h"
#include "rdcrc32.h"
#include "rdvarint.h"
#include "crc32c.h"

#if WITH_LZ4_EXT
#include <lz4frame.h>
#else
#include "lz4frame.h"
#endif
#if WITH_ZLIB
#include <zlib.h>
#endif
#if WITH_SNAPPY
#include "snappy.h"
#endif
#if WITH_ZSTD
#include "rdkafka_zstd.h"
#include <zstd.h>
#endif


/**
 * @brief Alignment-safe big-endian writers.
 *
 * The msgset crafting helpers below write into a char buffer at arbitrary
 * offsets. Casting `char *` to `int{16,32,64}_t *` triggers -Wcast-align
 * on stricter targets (and is undefined behaviour even on x86 strictly
 * speaking). Use memcpy() — the compiler lowers it to a single move on
 * supported architectures.
 */
static RD_INLINE void ut_put_be16(void *p, int16_t v) {
        int16_t be = htobe16(v);
        memcpy(p, &be, sizeof(be));
}
static RD_INLINE void ut_put_be32(void *p, int32_t v) {
        int32_t be = htobe32(v);
        memcpy(p, &be, sizeof(be));
}
static RD_INLINE void ut_put_be64(void *p, int64_t v) {
        int64_t be = htobe64(v);
        memcpy(p, &be, sizeof(be));
}


/**
 * @name Test helpers
 * @{
 */

/**
 * @brief Create a minimal share consumer for testing
 */
static rd_kafka_share_t *ut_create_test_share_consumer(void) {
        rd_kafka_conf_t *conf = rd_kafka_conf_new();
        rd_kafka_share_t *rkshare;
        char errstr[512];

        if (rd_kafka_conf_set(conf, "group.id", "ut-msgset-errors", errstr,
                              sizeof(errstr)) != RD_KAFKA_CONF_OK) {
                rd_kafka_conf_destroy(conf);
                return NULL;
        }

        /* Enable CRC checking for tests */
        if (rd_kafka_conf_set(conf, "check.crcs", "true", errstr,
                              sizeof(errstr)) != RD_KAFKA_CONF_OK) {
                rd_kafka_conf_destroy(conf);
                return NULL;
        }

        rkshare = rd_kafka_share_consumer_new(conf, errstr, sizeof(errstr));
        return rkshare;
}

static void ut_destroy_share_consumer(rd_kafka_share_t *rkshare) {
        if (!rkshare)
                return;
        rd_kafka_share_consumer_close(rkshare);
        rd_kafka_share_destroy(rkshare);
}

/**
 * @brief Create a mock topic partition
 */
static rd_kafka_toppar_t *
ut_create_mock_toppar(rd_kafka_t *rk, const char *topic, int32_t partition) {
        rd_kafka_topic_t *rkt = rd_kafka_topic_new(rk, topic, NULL);
        if (!rkt)
                return NULL;
        return rd_kafka_toppar_new(rkt, partition);
}

/**
 * @brief Helper to write MessageSet v2 header fields in big-endian
 */
static void ut_write_msgset_v2_header(char *buf,
                                      int64_t BaseOffset,
                                      int32_t Length,
                                      int32_t PartitionLeaderEpoch,
                                      int8_t MagicByte,
                                      int32_t Crc,
                                      int16_t Attributes,
                                      int32_t LastOffsetDelta,
                                      int64_t BaseTimestamp,
                                      int64_t MaxTimestamp,
                                      int64_t ProducerId,
                                      int16_t ProducerEpoch,
                                      int32_t BaseSequence,
                                      int32_t RecordCount) {
        size_t offset = 0;

        /* BaseOffset (int64) */
        ut_put_be64(buf + offset, BaseOffset);
        offset += 8;

        /* Length (int32) */
        ut_put_be32(buf + offset, Length);
        offset += 4;

        /* PartitionLeaderEpoch (int32) */
        ut_put_be32(buf + offset, PartitionLeaderEpoch);
        offset += 4;

        /* MagicByte (int8) */
        *(int8_t *)(buf + offset) = MagicByte;
        offset += 1;

        /* Crc (int32) */
        ut_put_be32(buf + offset, Crc);
        offset += 4;

        /* Attributes (int16) */
        ut_put_be16(buf + offset, Attributes);
        offset += 2;

        /* LastOffsetDelta (int32) */
        ut_put_be32(buf + offset, LastOffsetDelta);
        offset += 4;

        /* BaseTimestamp (int64) */
        ut_put_be64(buf + offset, BaseTimestamp);
        offset += 8;

        /* MaxTimestamp (int64) */
        ut_put_be64(buf + offset, MaxTimestamp);
        offset += 8;

        /* ProducerId (int64) */
        ut_put_be64(buf + offset, ProducerId);
        offset += 8;

        /* ProducerEpoch (int16) */
        ut_put_be16(buf + offset, ProducerEpoch);
        offset += 2;

        /* BaseSequence (int32) */
        ut_put_be32(buf + offset, BaseSequence);
        offset += 4;

        /* RecordCount (int32) */
        ut_put_be32(buf + offset, RecordCount);
        offset += 4;
}

#if WITH_ZSTD
/**
 * @brief Calculate correct CRC32C for MessageSet v2
 *        CRC covers from Attributes to end of records
 */
static uint32_t ut_calc_msgset_crc(const char *buf,
                                   size_t offset_to_attributes,
                                   size_t total_len) {
        /* CRC starts after MagicByte and Crc field itself */
        const void *data = buf + offset_to_attributes;
        size_t data_len  = total_len - offset_to_attributes;
        return rd_crc32c(0, data, data_len);
}
#endif /* WITH_ZSTD */

/**
 * @brief Write a varint (used in Record format)
 * @returns number of bytes written
 */
static size_t ut_write_varint(char *buf, int64_t value) {
        uint64_t uval = (value << 1) ^ (value >> 63); /* Zigzag encoding */
        size_t i      = 0;

        while (uval >= 0x80) {
                buf[i++] = (char)((uval & 0x7F) | 0x80);
                uval >>= 7;
        }
        buf[i++] = (char)(uval & 0x7F);
        return i;
}

/**
 * @brief Build a minimal valid Record v2
 * @returns size of record written
 */
static size_t ut_build_record_v2(char *buf,
                                 int32_t offset_delta,
                                 int64_t timestamp_delta,
                                 const char *key,
                                 size_t key_len,
                                 const char *value,
                                 size_t value_len) {
        size_t offset = 0;
        size_t len_offset;
        int32_t key_len_varint = key ? (int32_t)key_len : -1;
        int32_t val_len_varint = value ? (int32_t)value_len : -1;

        /* Reserve space for Length (varint) - we'll fill this in later */
        len_offset = offset;
        offset += 5; /* Max varint size for record length */

        /* Attributes (int8) */
        buf[offset++] = 0;

        /* TimestampDelta (varint) */
        offset += ut_write_varint(buf + offset, timestamp_delta);

        /* OffsetDelta (varint) */
        offset += ut_write_varint(buf + offset, offset_delta);

        /* KeyLen (varint) */
        offset += ut_write_varint(buf + offset, key_len_varint);

        /* Key bytes */
        if (key) {
                memcpy(buf + offset, key, key_len);
                offset += key_len;
        }

        /* ValueLen (varint) */
        offset += ut_write_varint(buf + offset, val_len_varint);

        /* Value bytes */
        if (value) {
                memcpy(buf + offset, value, value_len);
                offset += value_len;
        }

        /* Headers count (varint) - 0 headers */
        offset += ut_write_varint(buf + offset, 0);

        /* Calculate record length (everything after Length field) */
        size_t record_body_len = offset - len_offset - 5;

        /* Write actual Length at the beginning */
        size_t len_size = ut_write_varint(buf + len_offset, record_body_len);

        /* Compact the record if varint was smaller than 5 bytes */
        if (len_size < 5) {
                memmove(buf + len_offset + len_size, buf + len_offset + 5,
                        record_body_len);
                offset = len_offset + len_size + record_body_len;
        }

        return offset;
}

/**
 * @brief Build a complete valid MessageSet v2 with records
 * @returns total size of MessageSet
 */
static size_t ut_build_valid_msgset_v2(char *buf,
                                       int64_t base_offset,
                                       int32_t record_count,
                                       const char **values,
                                       size_t *value_lens) {
        size_t offset       = 0;
        size_t len_offset   = 8;
        size_t records_size = 0;
        int32_t i;
        char *records_buf;
        uint32_t crc;
        int32_t last_offset_delta = record_count > 0 ? record_count - 1 : 0;

        /* Build all records first to know total size */
        records_buf = rd_calloc(1, 8192);
        for (i = 0; i < record_count; i++) {
                records_size += ut_build_record_v2(
                    records_buf + records_size, i, /* offsetDelta */
                    0,                             /* timestampDelta */
                    NULL, 0,                       /* no key */
                    values ? values[i] : NULL,
                    values && value_lens ? value_lens[i] : 0);
        }

        /* BaseOffset */
        ut_put_be64(buf + offset, base_offset);
        offset += 8;

        /* Length - will update later */
        len_offset = offset;
        offset += 4;

        /* PartitionLeaderEpoch */
        ut_put_be32(buf + offset, -1);
        offset += 4;

        /* MagicByte */
        buf[offset++] = 2;

        /* CRC - placeholder, will calculate later */
        size_t crc_offset = offset;
        offset += 4;

        /* Attributes (no compression) */
        ut_put_be16(buf + offset, 0);
        offset += 2;

        /* LastOffsetDelta */
        ut_put_be32(buf + offset, last_offset_delta);
        offset += 4;

        /* BaseTimestamp */
        ut_put_be64(buf + offset, 0);
        offset += 8;

        /* MaxTimestamp */
        ut_put_be64(buf + offset, 0);
        offset += 8;

        /* ProducerId */
        ut_put_be64(buf + offset, -1);
        offset += 8;

        /* ProducerEpoch */
        ut_put_be16(buf + offset, -1);
        offset += 2;

        /* BaseSequence */
        ut_put_be32(buf + offset, -1);
        offset += 4;

        /* RecordCount */
        ut_put_be32(buf + offset, record_count);
        offset += 4;

        /* Copy records */
        memcpy(buf + offset, records_buf, records_size);
        offset += records_size;
        rd_free(records_buf);

        /* Calculate and write Length */
        int32_t length = (int32_t)(offset - len_offset - 4);
        ut_put_be32(buf + len_offset, length);

        /* Calculate and write CRC (covers Attributes to end) */
        crc = rd_crc32c(0, buf + crc_offset + 4, offset - crc_offset - 4);
        ut_put_be32(buf + crc_offset, crc);

        return offset;
}

/**@}*/


/**
 * @brief Test CRC error generates per-offset error ops with REJECT ack_type
 *
 * Creates a MessageSet v2 with intentionally wrong CRC and verifies:
 * - One error op per offset in range [BaseOffset, LastOffset]
 * - Each error op has REJECT ack_type
 * - Error code is RD_KAFKA_RESP_ERR__BAD_MSG
 */
static int unittest_msgset_crc_error_share_consumer(void) {
        rd_kafka_share_t *rkshare;
        rd_kafka_toppar_t *rktp;
        rd_kafka_buf_t *rkbuf;
        rd_kafka_q_t *response_q;
        char *msgset_data;
        size_t msgset_size;
        int64_t BaseOffset = 100;
        int32_t LastOffsetDelta =
            4; /* Offsets 100-104 inclusive = 5 messages */
        int expected_err_ops = 5;
        int i;
        struct rd_kafka_toppar_ver tver = {.version = 11};

        RD_UT_BEGIN();

        rkshare = ut_create_test_share_consumer();
        RD_UT_ASSERT(rkshare, "Failed to create share consumer");

        rktp = ut_create_mock_toppar(rkshare->rkshare_rk, "test-topic-crc", 0);
        RD_UT_ASSERT(rktp, "Failed to create toppar");

        response_q = rd_kafka_q_new(rkshare->rkshare_rk);

        /* Craft MessageSet v2 with wrong CRC */
        /* MessageSet v2 structure:
         * - BaseOffset (8) + Length (4) = 12 bytes before "Length" data starts
         * - Length field contains size of: PartitionLeaderEpoch (4) + MagicByte
         * (1)
         *   + Crc (4) + Attributes (2) + LastOffsetDelta (4) + BaseTimestamp
         * (8)
         *   + MaxTimestamp (8) + ProducerId (8) + ProducerEpoch (2)
         *   + BaseSequence (4) + RecordCount (4) + Records
         * - Minimum Length = 49 (just the header fields after Length)
         * - For this test, we need enough space for CRC validation
         */

        /* CRC validation needs: crc_len = Length - 4 - 1 - 4 bytes available
         * after reading up to Crc field (21 bytes read so far) */
        int32_t Length = 61 - 12;     /* Minimum: just the header, no records */
        msgset_size    = 12 + Length; /* BaseOffset + Length + data */
        msgset_data    = rd_calloc(1, msgset_size);

        ut_write_msgset_v2_header(
            msgset_data, BaseOffset,
            Length,     /* Length of data after BaseOffset+Length fields */
            -1,         /* PartitionLeaderEpoch */
            2,          /* MagicByte v2 */
            0xDEADBEEF, /* WRONG CRC - will trigger error */
            0,          /* Attributes: no compression */
            LastOffsetDelta, 0, /* BaseTimestamp */
            0,                  /* MaxTimestamp */
            -1,                 /* ProducerId */
            -1,                 /* ProducerEpoch */
            -1,                 /* BaseSequence */
            5 /* RecordCount */);

        /* Create shadow buffer from raw data */
        rkbuf = rd_kafka_buf_new_shadow(msgset_data, msgset_size, rd_free);
        rkbuf->rkbuf_rkb = rd_kafka_broker_internal(rkshare->rkshare_rk);

        /* Parse the MessageSet - should detect CRC error */
        rd_kafka_resp_err_t parse_err =
            rd_kafka_share_msgset_parse(rkbuf, rktp, NULL, &tver, response_q);

        RD_UT_ASSERT(parse_err == RD_KAFKA_RESP_ERR_NO_ERROR ||
                         parse_err == RD_KAFKA_RESP_ERR__BAD_MSG,
                     "Unexpected parse error: %s", rd_kafka_err2str(parse_err));

        /* Verify we got expected number of error ops */
        for (i = 0; i < expected_err_ops; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL,
                             "Expected error op %d of %d, got timeout", i + 1,
                             expected_err_ops);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR,
                             "Expected CONSUMER_ERR op, got %d", rko->rko_type);
                RD_UT_ASSERT(rko->rko_err == RD_KAFKA_RESP_ERR__BAD_MSG,
                             "Expected BAD_MSG error, got %s",
                             rd_kafka_err2str(rko->rko_err));
                RD_UT_ASSERT(rko->rko_u.err.offset == BaseOffset + i,
                             "Expected offset %" PRId64 ", got %" PRId64,
                             BaseOffset + i, rko->rko_u.err.offset);
                RD_UT_ASSERT(rko->rko_u.err.rkm.rkm_u.consumer.ack_type ==
                                 RD_KAFKA_SHARE_INTERNAL_ACK_REJECT,
                             "Expected REJECT ack_type for CRC error, got %d",
                             rko->rko_u.err.rkm.rkm_u.consumer.ack_type);
                rd_kafka_op_destroy(rko);
        }

        /* Verify no extra ops */
        {
                rd_kafka_op_t *rko;
                rko = rd_kafka_q_pop(response_q, 100, 0);
                RD_UT_ASSERT(rko == NULL, "Got unexpected extra op");
        }

        rd_kafka_buf_destroy(rkbuf);
        rd_kafka_q_destroy_owner(response_q);
        rd_kafka_toppar_destroy(rktp);
        ut_destroy_share_consumer(rkshare);

        RD_UT_PASS();
}


#if WITH_ZSTD
/**
 * @brief Test decompression error generates per-offset error ops with RELEASE
 *
 * Creates a MessageSet v2 with ZSTD compression but corrupted compressed data.
 * Verifies:
 * - One error op per offset in range [BaseOffset, LastOffset]
 * - Each error op has RELEASE ack_type (retryable error)
 * - Error code is RD_KAFKA_RESP_ERR__BAD_COMPRESSION
 */
static int unittest_msgset_decompression_error_share_consumer(void) {
        rd_kafka_share_t *rkshare;
        rd_kafka_toppar_t *rktp;
        rd_kafka_buf_t *rkbuf;
        rd_kafka_q_t *response_q;
        char *msgset_data;
        size_t msgset_size;
        int64_t BaseOffset = 200;
        int32_t LastOffsetDelta =
            2; /* Offsets 200-202 inclusive = 3 messages */
        int expected_err_ops = 3;
        int i;
        uint32_t correct_crc;
        size_t crc_offset = 17; /* Offset to CRC field in header */
        size_t attr_offset =
            21; /* Offset to Attributes field (where CRC starts) */
        struct rd_kafka_toppar_ver tver = {.version = 11};

        RD_UT_BEGIN();

        rkshare = ut_create_test_share_consumer();
        RD_UT_ASSERT(rkshare, "Failed to create share consumer");

        rktp = ut_create_mock_toppar(rkshare->rkshare_rk,
                                     "test-topic-decompress", 0);
        RD_UT_ASSERT(rktp, "Failed to create toppar");

        response_q = rd_kafka_q_new(rkshare->rkshare_rk);

        /* Craft MessageSet v2 with ZSTD compression but corrupted data */
        msgset_size = 200;
        msgset_data = rd_calloc(1, msgset_size);

        int32_t Length = msgset_size - 12;

        ut_write_msgset_v2_header(
            msgset_data, BaseOffset,
            Length, /* Length of data after BaseOffset+Length fields */
            -1,     /* PartitionLeaderEpoch */
            2,      /* MagicByte v2 */
            0,      /* CRC - will calculate correct one below */
            4,      /* Attributes: ZSTD compression (codec=4) */
            LastOffsetDelta, 0, /* BaseTimestamp */
            0,                  /* MaxTimestamp */
            -1,                 /* ProducerId */
            -1,                 /* ProducerEpoch */
            -1,                 /* BaseSequence */
            3 /* RecordCount */);

        /* Fill records section with garbage (corrupted ZSTD data) */
        memset(msgset_data + 61, 0xAB, msgset_size - 61);

        /* Calculate CORRECT CRC so we pass CRC check but fail decompression */
        correct_crc = ut_calc_msgset_crc(msgset_data, attr_offset, msgset_size);
        ut_put_be32(msgset_data + crc_offset, correct_crc);

        /* Create shadow buffer from raw data */
        rkbuf = rd_kafka_buf_new_shadow(msgset_data, msgset_size, rd_free);
        rkbuf->rkbuf_rkb = rd_kafka_broker_internal(rkshare->rkshare_rk);

        /* Parse the MessageSet - should detect decompression error */
        rd_kafka_share_msgset_parse(rkbuf, rktp, NULL, &tver, response_q);

        /* Verify we got expected number of error ops */
        for (i = 0; i < expected_err_ops; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL,
                             "Expected error op %d of %d, got timeout", i + 1,
                             expected_err_ops);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR,
                             "Expected CONSUMER_ERR op, got %d", rko->rko_type);
                RD_UT_ASSERT(rko->rko_err == RD_KAFKA_RESP_ERR__BAD_COMPRESSION,
                             "Expected BAD_COMPRESSION error, got %s",
                             rd_kafka_err2str(rko->rko_err));
                RD_UT_ASSERT(rko->rko_u.err.offset == BaseOffset + i,
                             "Expected offset %" PRId64 ", got %" PRId64,
                             BaseOffset + i, rko->rko_u.err.offset);
                RD_UT_ASSERT(
                    rko->rko_u.err.rkm.rkm_u.consumer.ack_type ==
                        RD_KAFKA_SHARE_INTERNAL_ACK_RELEASE,
                    "Expected RELEASE ack_type for decompression error, got %d",
                    rko->rko_u.err.rkm.rkm_u.consumer.ack_type);
                rd_kafka_op_destroy(rko);
        }

        /* Verify no extra ops */
        {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 100, 0);
                RD_UT_ASSERT(rko == NULL, "Unexpected extra op");
        }

        rd_kafka_buf_destroy(rkbuf);
        rd_kafka_q_destroy_owner(response_q);
        rd_kafka_toppar_destroy(rktp);
        ut_destroy_share_consumer(rkshare);

        RD_UT_PASS();
}
#endif /* WITH_ZSTD */


/**
 * @brief Test unsupported MagicByte generates per-offset error ops with REJECT
 *
 * Creates a MessageSet with MagicByte=99 (unsupported future version).
 * Verifies:
 * - One error op per offset in range [BaseOffset, LastOffset]
 * - Each error op has REJECT ack_type (permanent error)
 * - Error code is RD_KAFKA_RESP_ERR__NOT_IMPLEMENTED
 */
static int unittest_msgset_unsupported_magic_share_consumer(void) {
        rd_kafka_share_t *rkshare;
        rd_kafka_toppar_t *rktp;
        rd_kafka_buf_t *rkbuf;
        rd_kafka_q_t *response_q;
        char *msgset_data;
        size_t msgset_size;
        int64_t BaseOffset = 300;
        int32_t LastOffsetDelta =
            9; /* Offsets 300-309 inclusive = 10 messages */
        int expected_err_ops = 10;
        int i;
        struct rd_kafka_toppar_ver tver = {.version = 11};

        RD_UT_BEGIN();

        rkshare = ut_create_test_share_consumer();
        RD_UT_ASSERT(rkshare, "Failed to create share consumer");

        rktp =
            ut_create_mock_toppar(rkshare->rkshare_rk, "test-topic-magic", 0);
        RD_UT_ASSERT(rktp, "Failed to create toppar");

        response_q = rd_kafka_q_new(rkshare->rkshare_rk);

        /* Craft MessageSet with unsupported MagicByte */
        msgset_size = 200;
        msgset_data = rd_calloc(1, msgset_size);

        int32_t Length = msgset_size - 12;

        ut_write_msgset_v2_header(
            msgset_data, BaseOffset,
            Length, /* Length of data after BaseOffset+Length fields */
            -1,     /* PartitionLeaderEpoch */
            99,     /* UNSUPPORTED MagicByte - will trigger error */
            0,      /* CRC - doesn't matter, won't get that far */
            0,      /* Attributes */
            LastOffsetDelta, 0, /* BaseTimestamp */
            0,                  /* MaxTimestamp */
            -1,                 /* ProducerId */
            -1,                 /* ProducerEpoch */
            -1,                 /* BaseSequence */
            10 /* RecordCount */);

        /* Create shadow buffer from raw data */
        rkbuf = rd_kafka_buf_new_shadow(msgset_data, msgset_size, rd_free);
        rkbuf->rkbuf_rkb = rd_kafka_broker_internal(rkshare->rkshare_rk);

        /* Parse the MessageSet - should detect unsupported MagicByte */
        rd_kafka_share_msgset_parse(rkbuf, rktp, NULL, &tver, response_q);

        /* Verify we got expected number of error ops */
        for (i = 0; i < expected_err_ops; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL,
                             "Expected error op %d of %d, got timeout", i + 1,
                             expected_err_ops);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR,
                             "Expected CONSUMER_ERR op, got %d", rko->rko_type);
                RD_UT_ASSERT(rko->rko_err == RD_KAFKA_RESP_ERR__NOT_IMPLEMENTED,
                             "Expected NOT_IMPLEMENTED error, got %s",
                             rd_kafka_err2str(rko->rko_err));
                RD_UT_ASSERT(rko->rko_u.err.offset == BaseOffset + i,
                             "Expected offset %" PRId64 ", got %" PRId64,
                             BaseOffset + i, rko->rko_u.err.offset);
                RD_UT_ASSERT(
                    rko->rko_u.err.rkm.rkm_u.consumer.ack_type ==
                        RD_KAFKA_SHARE_INTERNAL_ACK_REJECT,
                    "Expected REJECT ack_type for unsupported MagicByte, got "
                    "%d",
                    rko->rko_u.err.rkm.rkm_u.consumer.ack_type);
                rd_kafka_op_destroy(rko);
        }

        /* Verify no extra ops */
        {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 100, 0);
                RD_UT_ASSERT(rko == NULL, "Unexpected extra op");
        }

        rd_kafka_buf_destroy(rkbuf);
        rd_kafka_q_destroy_owner(response_q);
        rd_kafka_toppar_destroy(rktp);
        ut_destroy_share_consumer(rkshare);

        RD_UT_PASS();
}


/**
 * @brief Test mixed scenario: Success → CRC Error → Success
 *
 * Verifies parser correctly handles:
 * - MessageSet 1: 3 successful messages (offsets 100-102)
 * - MessageSet 2: CRC error covering 5 messages (offsets 103-107)
 * - MessageSet 3: 2 successful messages (offsets 108-109)
 */
static int unittest_msgset_mixed_success_crc_success(void) {
        rd_kafka_share_t *rkshare;
        rd_kafka_toppar_t *rktp;
        rd_kafka_buf_t *rkbuf;
        rd_kafka_q_t *response_q;
        char *buffer;
        size_t buffer_size              = 4096;
        size_t offset                   = 0;
        struct rd_kafka_toppar_ver tver = {.version = 11};
        const char *values[] = {"msg1", "msg2", "msg3", "msg4", "msg5"};
        size_t value_lens[]  = {4, 4, 4, 4, 4};
        int i;

        RD_UT_BEGIN();

        rkshare = ut_create_test_share_consumer();
        RD_UT_ASSERT(rkshare, "Failed to create share consumer");

        rktp =
            ut_create_mock_toppar(rkshare->rkshare_rk, "test-topic-mixed", 0);
        RD_UT_ASSERT(rktp, "Failed to create toppar");

        response_q = rd_kafka_q_new(rkshare->rkshare_rk);
        buffer     = rd_calloc(1, buffer_size);

        /* MessageSet 1: Valid with 3 messages (offsets 100-102) */
        offset += ut_build_valid_msgset_v2(buffer + offset, 100, 3, values,
                                           value_lens);

        /* MessageSet 2: CRC error with 5 messages (offsets 103-107) */
        int64_t BaseOffset2      = 103;
        int32_t LastOffsetDelta2 = 4;
        int32_t Length2          = 61 - 12; /* Just header */
        ut_write_msgset_v2_header(buffer + offset, BaseOffset2, Length2, -1, 2,
                                  0xBADC0C, /* Wrong CRC */
                                  0, LastOffsetDelta2, 0, 0, -1, -1, -1, 5);
        offset += 12 + Length2;

        /* MessageSet 3: Valid with 2 messages (offsets 108-109) */
        const char *values3[] = {"msg6", "msg7"};
        size_t value_lens3[]  = {4, 4};
        offset += ut_build_valid_msgset_v2(buffer + offset, 108, 2, values3,
                                           value_lens3);

        /* Parse all MessageSets */
        rkbuf            = rd_kafka_buf_new_shadow(buffer, offset, rd_free);
        rkbuf->rkbuf_rkb = rd_kafka_broker_internal(rkshare->rkshare_rk);

        rd_kafka_share_msgset_parse(rkbuf, rktp, NULL, &tver, response_q);

        /* Verify MessageSet 1: 3 FETCH ops with offsets 100-102 */
        for (i = 0; i < 3; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected FETCH op %d, got timeout",
                             i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_FETCH,
                             "Expected FETCH op, got %d", rko->rko_type);
                RD_UT_ASSERT(rko->rko_u.fetch.rkm.rkm_offset == 100 + i,
                             "Expected offset %d, got %" PRId64, 100 + i,
                             rko->rko_u.fetch.rkm.rkm_offset);
                rd_kafka_op_destroy(rko);
        }

        /* Verify MessageSet 2: 5 CONSUMER_ERR ops with offsets 103-107 */
        for (i = 0; i < 5; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL,
                             "Expected CRC error op %d, got timeout", i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR,
                             "Expected CONSUMER_ERR op, got %d", rko->rko_type);
                RD_UT_ASSERT(rko->rko_err == RD_KAFKA_RESP_ERR__BAD_MSG,
                             "Expected BAD_MSG error, got %s",
                             rd_kafka_err2str(rko->rko_err));
                RD_UT_ASSERT(rko->rko_u.err.offset == 103 + i,
                             "Expected offset %d, got %" PRId64, 103 + i,
                             rko->rko_u.err.offset);
                RD_UT_ASSERT(rko->rko_u.err.rkm.rkm_u.consumer.ack_type ==
                                 RD_KAFKA_SHARE_INTERNAL_ACK_REJECT,
                             "Expected REJECT ack_type");
                rd_kafka_op_destroy(rko);
        }

        /* Verify MessageSet 3: 2 FETCH ops with offsets 108-109 */
        for (i = 0; i < 2; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected FETCH op %d, got timeout",
                             i + 3);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_FETCH,
                             "Expected FETCH op, got %d", rko->rko_type);
                RD_UT_ASSERT(rko->rko_u.fetch.rkm.rkm_offset == 108 + i,
                             "Expected offset %d, got %" PRId64, 108 + i,
                             rko->rko_u.fetch.rkm.rkm_offset);
                rd_kafka_op_destroy(rko);
        }

        /* Verify no extra ops */
        {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 100, 0);
                RD_UT_ASSERT(rko == NULL, "Unexpected extra op");
        }

        rd_kafka_buf_destroy(rkbuf);
        rd_kafka_q_destroy_owner(response_q);
        rd_kafka_toppar_destroy(rktp);
        ut_destroy_share_consumer(rkshare);

        RD_UT_PASS();
}


#if WITH_ZSTD
/**
 * @brief Test mixed scenario: CRC Error → Success → Decompression Error
 *
 * Verifies parser correctly handles:
 * - MessageSet 1: CRC error covering 2 messages (offsets 200-201)
 * - MessageSet 2: 4 successful messages (offsets 202-205)
 * - MessageSet 3: Decompression error covering 3 messages (offsets 206-208)
 */
static int unittest_msgset_mixed_crc_success_decomp(void) {
        rd_kafka_share_t *rkshare;
        rd_kafka_toppar_t *rktp;
        rd_kafka_buf_t *rkbuf;
        rd_kafka_q_t *response_q;
        char *buffer;
        size_t buffer_size              = 4096;
        size_t offset                   = 0;
        struct rd_kafka_toppar_ver tver = {.version = 11};
        const char *values[]            = {"a", "b", "c", "d"};
        size_t value_lens[]             = {1, 1, 1, 1};
        int i;

        RD_UT_BEGIN();

        rkshare = ut_create_test_share_consumer();
        RD_UT_ASSERT(rkshare, "Failed to create share consumer");

        rktp =
            ut_create_mock_toppar(rkshare->rkshare_rk, "test-topic-mixed2", 0);
        RD_UT_ASSERT(rktp, "Failed to create toppar");

        response_q = rd_kafka_q_new(rkshare->rkshare_rk);
        buffer     = rd_calloc(1, buffer_size);

        /* MessageSet 1: CRC error with 2 messages (offsets 200-201) */
        ut_write_msgset_v2_header(buffer + offset, 200, 61 - 12, -1, 2,
                                  0xDEADC0C, 0, 1, 0, 0, -1, -1, -1, 2);
        offset += 12 + (61 - 12);

        /* MessageSet 2: Valid with 4 messages (offsets 202-205) */
        offset += ut_build_valid_msgset_v2(buffer + offset, 202, 4, values,
                                           value_lens);

        /* MessageSet 3: Decompression error with 3 messages (offsets 206-208)
         */
        char corrupted_data[16] = {0xDE, 0xAD, 0xBE, 0xEF}; /* Garbage */
        size_t decomp_start     = offset;
        ut_write_msgset_v2_header(buffer + offset, 206,
                                  49 + sizeof(corrupted_data), -1, 2, 0,
                                  4, /* ZSTD compression */
                                  2, 0, 0, -1, -1, -1, 3);
        offset += 61;
        memcpy(buffer + offset, corrupted_data, sizeof(corrupted_data));
        offset += sizeof(corrupted_data);
        /* Fix CRC for decompression error (CRC is valid, data is corrupt) */
        uint32_t crc = rd_crc32c(0, buffer + decomp_start + 21,
                                 49 + sizeof(corrupted_data) - 4 - 1 - 4);
        ut_put_be32(buffer + decomp_start + 17, crc);

        /* Parse all MessageSets */
        rkbuf            = rd_kafka_buf_new_shadow(buffer, offset, rd_free);
        rkbuf->rkbuf_rkb = rd_kafka_broker_internal(rkshare->rkshare_rk);

        rd_kafka_share_msgset_parse(rkbuf, rktp, NULL, &tver, response_q);

        /* Verify MessageSet 1: 2 CRC error ops (offsets 200-201) */
        for (i = 0; i < 2; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected CRC error op %d", i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR,
                             "Expected CONSUMER_ERR");
                RD_UT_ASSERT(rko->rko_err == RD_KAFKA_RESP_ERR__BAD_MSG,
                             "Expected BAD_MSG");
                RD_UT_ASSERT(rko->rko_u.err.rkm.rkm_u.consumer.ack_type ==
                                 RD_KAFKA_SHARE_INTERNAL_ACK_REJECT,
                             "Expected REJECT");
                rd_kafka_op_destroy(rko);
        }

        /* Verify MessageSet 2: 4 successful FETCH ops (offsets 202-205) */
        for (i = 0; i < 4; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected FETCH op %d", i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_FETCH,
                             "Expected FETCH op");
                RD_UT_ASSERT(rko->rko_u.fetch.rkm.rkm_offset == 202 + i,
                             "Expected offset %d", 202 + i);
                rd_kafka_op_destroy(rko);
        }

        /* Verify MessageSet 3: 3 decompression error ops (offsets 206-208) */
        for (i = 0; i < 3; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected decomp error op %d", i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR,
                             "Expected CONSUMER_ERR");
                RD_UT_ASSERT(rko->rko_err == RD_KAFKA_RESP_ERR__BAD_COMPRESSION,
                             "Expected BAD_COMPRESSION");
                RD_UT_ASSERT(rko->rko_u.err.rkm.rkm_u.consumer.ack_type ==
                                 RD_KAFKA_SHARE_INTERNAL_ACK_RELEASE,
                             "Expected RELEASE");
                rd_kafka_op_destroy(rko);
        }

        /* Verify no extra ops */
        {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 100, 0);
                RD_UT_ASSERT(rko == NULL, "Unexpected extra op");
        }

        rd_kafka_buf_destroy(rkbuf);
        rd_kafka_q_destroy_owner(response_q);
        rd_kafka_toppar_destroy(rktp);
        ut_destroy_share_consumer(rkshare);

        RD_UT_PASS();
}
#endif /* WITH_ZSTD */


/**
 * @brief Test mixed scenario: Unsupported Magic → Success → CRC Error → Success
 *
 * Verifies parser correctly handles:
 * - MessageSet 1: Unsupported MagicByte covering 3 messages (offsets 300-302)
 * - MessageSet 2: 1 successful message (offset 303)
 * - MessageSet 3: CRC error covering 2 messages (offsets 304-305)
 * - MessageSet 4: 5 successful messages (offsets 306-310)
 */
static int unittest_msgset_mixed_magic_success_crc_success(void) {
        rd_kafka_share_t *rkshare;
        rd_kafka_toppar_t *rktp;
        rd_kafka_buf_t *rkbuf;
        rd_kafka_q_t *response_q;
        char *buffer;
        size_t buffer_size              = 4096;
        size_t offset                   = 0;
        struct rd_kafka_toppar_ver tver = {.version = 11};
        const char *value1              = "x";
        size_t value_len1               = 1;
        const char *values5[]           = {"a", "b", "c", "d", "e"};
        size_t value_lens5[]            = {1, 1, 1, 1, 1};
        int i;

        RD_UT_BEGIN();

        rkshare = ut_create_test_share_consumer();
        RD_UT_ASSERT(rkshare, "Failed to create share consumer");

        rktp =
            ut_create_mock_toppar(rkshare->rkshare_rk, "test-topic-mixed3", 0);
        RD_UT_ASSERT(rktp, "Failed to create toppar");

        response_q = rd_kafka_q_new(rkshare->rkshare_rk);
        buffer     = rd_calloc(1, buffer_size);

        /* MessageSet 1: Unsupported MagicByte=99, 3 messages (offsets 300-302)
         */
        ut_write_msgset_v2_header(buffer + offset, 300, 61 - 12, -1,
                                  99, /* Unsupported */
                                  0, 0, 2, 0, 0, -1, -1, -1, 3);
        offset += 12 + (61 - 12);

        /* MessageSet 2: Valid with 1 message (offset 303) */
        offset += ut_build_valid_msgset_v2(buffer + offset, 303, 1, &value1,
                                           &value_len1);

        /* MessageSet 3: CRC error, 2 messages (offsets 304-305) */
        ut_write_msgset_v2_header(buffer + offset, 304, 61 - 12, -1, 2,
                                  0xBADBAD, 0, 1, 0, 0, -1, -1, -1, 2);
        offset += 12 + (61 - 12);

        /* MessageSet 4: Valid with 5 messages (offsets 306-310) */
        offset += ut_build_valid_msgset_v2(buffer + offset, 306, 5, values5,
                                           value_lens5);

        /* Parse all MessageSets */
        rkbuf            = rd_kafka_buf_new_shadow(buffer, offset, rd_free);
        rkbuf->rkbuf_rkb = rd_kafka_broker_internal(rkshare->rkshare_rk);

        rd_kafka_share_msgset_parse(rkbuf, rktp, NULL, &tver, response_q);

        /* Verify MessageSet 1: 3 unsupported magic error ops (offsets 300-302)
         */
        for (i = 0; i < 3; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected magic error op %d", i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR,
                             "Expected CONSUMER_ERR");
                RD_UT_ASSERT(rko->rko_err == RD_KAFKA_RESP_ERR__NOT_IMPLEMENTED,
                             "Expected NOT_IMPLEMENTED");
                RD_UT_ASSERT(rko->rko_u.err.rkm.rkm_u.consumer.ack_type ==
                                 RD_KAFKA_SHARE_INTERNAL_ACK_REJECT,
                             "Expected REJECT");
                rd_kafka_op_destroy(rko);
        }

        /* Verify MessageSet 2: 1 successful FETCH op (offset 303) */
        {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected FETCH op");
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_FETCH,
                             "Expected FETCH op");
                RD_UT_ASSERT(rko->rko_u.fetch.rkm.rkm_offset == 303,
                             "Expected offset 303");
                rd_kafka_op_destroy(rko);
        }

        /* Verify MessageSet 3: 2 CRC error ops (offsets 304-305) */
        for (i = 0; i < 2; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected CRC error op %d", i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR,
                             "Expected CONSUMER_ERR");
                RD_UT_ASSERT(rko->rko_err == RD_KAFKA_RESP_ERR__BAD_MSG,
                             "Expected BAD_MSG");
                RD_UT_ASSERT(rko->rko_u.err.rkm.rkm_u.consumer.ack_type ==
                                 RD_KAFKA_SHARE_INTERNAL_ACK_REJECT,
                             "Expected REJECT");
                rd_kafka_op_destroy(rko);
        }

        /* Verify MessageSet 4: 5 successful FETCH ops (offsets 306-310) */
        for (i = 0; i < 5; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected FETCH op %d", i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_FETCH,
                             "Expected FETCH op");
                RD_UT_ASSERT(rko->rko_u.fetch.rkm.rkm_offset == 306 + i,
                             "Expected offset %d", 306 + i);
                rd_kafka_op_destroy(rko);
        }

        /* Verify no extra ops */
        {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 100, 0);
                RD_UT_ASSERT(rko == NULL, "Unexpected extra op");
        }

        rd_kafka_buf_destroy(rkbuf);
        rd_kafka_q_destroy_owner(response_q);
        rd_kafka_toppar_destroy(rktp);
        ut_destroy_share_consumer(rkshare);

        RD_UT_PASS();
}


/**
 * @brief Test all successful MessageSets
 *
 * Verifies parser correctly handles multiple consecutive successful
 * MessageSets:
 * - MessageSet 1: 2 messages (offsets 400-401)
 * - MessageSet 2: 3 messages (offsets 402-404)
 * - MessageSet 3: 1 message (offset 405)
 * - MessageSet 4: 4 messages (offsets 406-409)
 */
static int unittest_msgset_all_success(void) {
        rd_kafka_share_t *rkshare;
        rd_kafka_toppar_t *rktp;
        rd_kafka_buf_t *rkbuf;
        rd_kafka_q_t *response_q;
        char *buffer;
        size_t buffer_size              = 4096;
        size_t offset                   = 0;
        struct rd_kafka_toppar_ver tver = {.version = 11};
        const char *values2[]           = {"m1", "m2"};
        size_t value_lens2[]            = {2, 2};
        const char *values3[]           = {"m3", "m4", "m5"};
        size_t value_lens3[]            = {2, 2, 2};
        const char *value1              = "m6";
        size_t value_len1               = 2;
        const char *values4[]           = {"m7", "m8", "m9", "m10"};
        size_t value_lens4[]            = {2, 2, 2, 3};
        int i;

        RD_UT_BEGIN();

        rkshare = ut_create_test_share_consumer();
        RD_UT_ASSERT(rkshare, "Failed to create share consumer");

        rktp =
            ut_create_mock_toppar(rkshare->rkshare_rk, "test-topic-success", 0);
        RD_UT_ASSERT(rktp, "Failed to create toppar");

        response_q = rd_kafka_q_new(rkshare->rkshare_rk);
        buffer     = rd_calloc(1, buffer_size);

        /* Build 4 valid MessageSets */
        offset += ut_build_valid_msgset_v2(buffer + offset, 400, 2, values2,
                                           value_lens2);
        offset += ut_build_valid_msgset_v2(buffer + offset, 402, 3, values3,
                                           value_lens3);
        offset += ut_build_valid_msgset_v2(buffer + offset, 405, 1, &value1,
                                           &value_len1);
        offset += ut_build_valid_msgset_v2(buffer + offset, 406, 4, values4,
                                           value_lens4);

        /* Parse all MessageSets */
        rkbuf            = rd_kafka_buf_new_shadow(buffer, offset, rd_free);
        rkbuf->rkbuf_rkb = rd_kafka_broker_internal(rkshare->rkshare_rk);

        rd_kafka_share_msgset_parse(rkbuf, rktp, NULL, &tver, response_q);

        /* Verify all 10 messages received successfully (offsets 400-409) */
        for (i = 0; i < 10; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected FETCH op %d, got timeout",
                             i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_FETCH,
                             "Expected FETCH op, got %d", rko->rko_type);
                RD_UT_ASSERT(rko->rko_u.fetch.rkm.rkm_offset == 400 + i,
                             "Expected offset %d, got %" PRId64, 400 + i,
                             rko->rko_u.fetch.rkm.rkm_offset);
                rd_kafka_op_destroy(rko);
        }

        /* Verify no extra ops */
        {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 100, 0);
                RD_UT_ASSERT(rko == NULL, "Unexpected extra op");
        }

        rd_kafka_buf_destroy(rkbuf);
        rd_kafka_q_destroy_owner(response_q);
        rd_kafka_toppar_destroy(rktp);
        ut_destroy_share_consumer(rkshare);

        RD_UT_PASS();
}


/**
 * @brief Test all error MessageSets in sequence
 *
 * Verifies parser correctly handles consecutive errors:
 * - MessageSet 1: CRC error, 2 messages (offsets 500-501)
 * - MessageSet 2: Unsupported MagicByte, 1 message (offset 502)
 * - MessageSet 3: CRC error, 3 messages (offsets 503-505)
 */
static int unittest_msgset_all_errors(void) {
        rd_kafka_share_t *rkshare;
        rd_kafka_toppar_t *rktp;
        rd_kafka_buf_t *rkbuf;
        rd_kafka_q_t *response_q;
        char *buffer;
        size_t buffer_size              = 4096;
        size_t offset                   = 0;
        struct rd_kafka_toppar_ver tver = {.version = 11};
        int i;

        RD_UT_BEGIN();

        rkshare = ut_create_test_share_consumer();
        RD_UT_ASSERT(rkshare, "Failed to create share consumer");

        rktp =
            ut_create_mock_toppar(rkshare->rkshare_rk, "test-topic-errors", 0);
        RD_UT_ASSERT(rktp, "Failed to create toppar");

        response_q = rd_kafka_q_new(rkshare->rkshare_rk);
        buffer     = rd_calloc(1, buffer_size);

        /* MessageSet 1: CRC error, 2 messages (offsets 500-501) */
        ut_write_msgset_v2_header(buffer + offset, 500, 61 - 12, -1, 2,
                                  0xBADC001, 0, 1, 0, 0, -1, -1, -1, 2);
        offset += 61;

        /* MessageSet 2: Unsupported MagicByte, 1 message (offset 502) */
        ut_write_msgset_v2_header(buffer + offset, 502, 61 - 12, -1, 99, 0, 0,
                                  0, 0, 0, -1, -1, -1, 1);
        offset += 61;

        /* MessageSet 3: CRC error, 3 messages (offsets 503-505) */
        ut_write_msgset_v2_header(buffer + offset, 503, 61 - 12, -1, 2,
                                  0xBADC002, 0, 2, 0, 0, -1, -1, -1, 3);
        offset += 61;

        RD_UT_SAY("Buffer size: %zu bytes", offset);

        /* Parse all MessageSets */
        rkbuf            = rd_kafka_buf_new_shadow(buffer, offset, rd_free);
        rkbuf->rkbuf_rkb = rd_kafka_broker_internal(rkshare->rkshare_rk);

        rd_kafka_resp_err_t parse_err =
            rd_kafka_share_msgset_parse(rkbuf, rktp, NULL, &tver, response_q);

        RD_UT_SAY("Parse returned: %s", rd_kafka_err2str(parse_err));

        /* Verify MessageSet 1: 2 CRC error ops (offsets 500-501) */
        for (i = 0; i < 2; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected CRC error op %d", i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR,
                             "Expected CONSUMER_ERR");
                RD_UT_ASSERT(rko->rko_err == RD_KAFKA_RESP_ERR__BAD_MSG,
                             "Expected BAD_MSG");
                rd_kafka_op_destroy(rko);
        }

        /* Verify MessageSet 2: 1 unsupported magic error op (offset 502) */
        {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected magic error op");
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR,
                             "Expected CONSUMER_ERR");
                RD_UT_ASSERT(rko->rko_err == RD_KAFKA_RESP_ERR__NOT_IMPLEMENTED,
                             "Expected NOT_IMPLEMENTED");
                rd_kafka_op_destroy(rko);
        }

        /* Verify MessageSet 3: 3 CRC error ops (offsets 503-505) */
        for (i = 0; i < 3; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected CRC error op %d", i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR,
                             "Expected CONSUMER_ERR");
                RD_UT_ASSERT(rko->rko_err == RD_KAFKA_RESP_ERR__BAD_MSG,
                             "Expected BAD_MSG");
                rd_kafka_op_destroy(rko);
        }

        /* Verify no extra ops */
        {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 100, 0);
                RD_UT_ASSERT(rko == NULL, "Unexpected extra op");
        }

        rd_kafka_buf_destroy(rkbuf);
        rd_kafka_q_destroy_owner(response_q);
        rd_kafka_toppar_destroy(rktp);
        ut_destroy_share_consumer(rkshare);

        RD_UT_PASS();
}


#if WITH_ZSTD
/**
 * @brief Test all 3 error types interleaved with valid messages
 *
 * Verifies parser continues through all error types:
 * - MessageSet 1: CRC error (10 messages, offsets 0-9)
 * - MessageSet 2: Valid (10 messages, offsets 10-19)
 * - MessageSet 3: Decompression error (10 messages, offsets 20-29)
 * - MessageSet 4: Valid (10 messages, offsets 30-39)
 * - MessageSet 5: Unsupported MagicByte (10 messages, offsets 40-49)
 * - MessageSet 6: Valid (10 messages, offsets 50-59)
 *
 * This is the critical test case: all batches must be processed,
 * with valid messages delivered even after errors.
 */
static int unittest_msgset_all_error_types_with_valid(void) {
        rd_kafka_share_t *rkshare;
        rd_kafka_toppar_t *rktp;
        rd_kafka_buf_t *rkbuf;
        rd_kafka_q_t *response_q;
        char *buffer;
        size_t buffer_size              = 8192;
        size_t offset                   = 0;
        struct rd_kafka_toppar_ver tver = {.version = 11};
        const char *values[]            = {"a", "b", "c", "d", "e",
                                           "f", "g", "h", "i", "j"};
        size_t value_lens[]             = {1, 1, 1, 1, 1, 1, 1, 1, 1, 1};
        int i;

        RD_UT_BEGIN();

        rkshare = ut_create_test_share_consumer();
        RD_UT_ASSERT(rkshare, "Failed to create share consumer");

        rktp = ut_create_mock_toppar(rkshare->rkshare_rk,
                                     "test-topic-all-errors", 0);
        RD_UT_ASSERT(rktp, "Failed to create toppar");

        response_q = rd_kafka_q_new(rkshare->rkshare_rk);
        buffer     = rd_calloc(1, buffer_size);

        /* MessageSet 1: CRC error with 10 messages (offsets 0-9) */
        ut_write_msgset_v2_header(buffer + offset, 0, 100, -1, 2, 0xBADC0001, 0,
                                  9, 0, 0, -1, -1, -1, 10);
        offset += 112;

        /* MessageSet 2: Valid with 10 messages (offsets 10-19) */
        offset += ut_build_valid_msgset_v2(buffer + offset, 10, 10, values,
                                           value_lens);

        /* MessageSet 3: Decompression error with 10 messages (offsets 20-29) */
        char corrupted_data[32];
        memset(corrupted_data, 0xDE, sizeof(corrupted_data));
        size_t decomp_start = offset;
        ut_write_msgset_v2_header(buffer + offset, 20,
                                  49 + sizeof(corrupted_data), -1, 2, 0,
                                  4, /* ZSTD compression */
                                  9, 0, 0, -1, -1, -1, 10);
        offset += 61;
        memcpy(buffer + offset, corrupted_data, sizeof(corrupted_data));
        offset += sizeof(corrupted_data);
        /* Fix CRC for decompression error (CRC valid, data corrupt) */
        uint32_t crc = rd_crc32c(0, buffer + decomp_start + 21,
                                 49 + sizeof(corrupted_data) - 4 - 1 - 4);
        ut_put_be32(buffer + decomp_start + 17, crc);

        /* MessageSet 4: Valid with 10 messages (offsets 30-39) */
        offset += ut_build_valid_msgset_v2(buffer + offset, 30, 10, values,
                                           value_lens);

        /* MessageSet 5: Unsupported MagicByte with 10 messages (offsets 40-49)
         */
        ut_write_msgset_v2_header(buffer + offset, 40, 100, -1,
                                  99, /* Bad magic */
                                  0, 0, 9, 0, 0, -1, -1, -1, 10);
        offset += 112;

        /* MessageSet 6: Valid with 10 messages (offsets 50-59) */
        offset += ut_build_valid_msgset_v2(buffer + offset, 50, 10, values,
                                           value_lens);

        RD_UT_SAY("Total buffer size: %zu bytes, 6 MessageSets", offset);

        /* Parse all MessageSets */
        rkbuf            = rd_kafka_buf_new_shadow(buffer, offset, rd_free);
        rkbuf->rkbuf_rkb = rd_kafka_broker_internal(rkshare->rkshare_rk);

        rd_kafka_share_msgset_parse(rkbuf, rktp, NULL, &tver, response_q);

        /* Verify MessageSet 1: 10 CRC error ops (offsets 0-9) */
        RD_UT_SAY("Verifying MessageSet 1: CRC errors");
        for (i = 0; i < 10; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL,
                             "Expected CRC error op %d of 10, got timeout", i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR,
                             "Expected CONSUMER_ERR, got %d", rko->rko_type);
                RD_UT_ASSERT(rko->rko_err == RD_KAFKA_RESP_ERR__BAD_MSG,
                             "Expected BAD_MSG, got %s",
                             rd_kafka_err2str(rko->rko_err));
                RD_UT_ASSERT(rko->rko_u.err.offset == 0 + i,
                             "Expected offset %d, got %" PRId64, i,
                             rko->rko_u.err.offset);
                RD_UT_ASSERT(rko->rko_u.err.rkm.rkm_u.consumer.ack_type ==
                                 RD_KAFKA_SHARE_INTERNAL_ACK_REJECT,
                             "Expected REJECT ack_type for CRC error");
                rd_kafka_op_destroy(rko);
        }

        /* Verify MessageSet 2: 10 successful FETCH ops (offsets 10-19) */
        RD_UT_SAY("Verifying MessageSet 2: Valid messages");
        for (i = 0; i < 10; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected FETCH op %d of 10", i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_FETCH,
                             "Expected FETCH op, got %d", rko->rko_type);
                RD_UT_ASSERT(rko->rko_u.fetch.rkm.rkm_offset == 10 + i,
                             "Expected offset %d, got %" PRId64, 10 + i,
                             rko->rko_u.fetch.rkm.rkm_offset);
                rd_kafka_op_destroy(rko);
        }

        /* Verify MessageSet 3: 10 decompression error ops (offsets 20-29) */
        RD_UT_SAY("Verifying MessageSet 3: Decompression errors");
        for (i = 0; i < 10; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected decomp error op %d of 10",
                             i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR,
                             "Expected CONSUMER_ERR, got %d", rko->rko_type);
                RD_UT_ASSERT(rko->rko_err == RD_KAFKA_RESP_ERR__BAD_COMPRESSION,
                             "Expected BAD_COMPRESSION, got %s",
                             rd_kafka_err2str(rko->rko_err));
                RD_UT_ASSERT(rko->rko_u.err.offset == 20 + i,
                             "Expected offset %d, got %" PRId64, 20 + i,
                             rko->rko_u.err.offset);
                RD_UT_ASSERT(
                    rko->rko_u.err.rkm.rkm_u.consumer.ack_type ==
                        RD_KAFKA_SHARE_INTERNAL_ACK_RELEASE,
                    "Expected RELEASE ack_type for decompression error");
                rd_kafka_op_destroy(rko);
        }

        /* Verify MessageSet 4: 10 successful FETCH ops (offsets 30-39) */
        RD_UT_SAY("Verifying MessageSet 4: Valid messages after decomp error");
        for (i = 0; i < 10; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL,
                             "Expected FETCH op %d of 10 after decomp error, "
                             "got timeout "
                             "(BUG: parser stopped!)",
                             i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_FETCH,
                             "Expected FETCH op, got %d", rko->rko_type);
                RD_UT_ASSERT(rko->rko_u.fetch.rkm.rkm_offset == 30 + i,
                             "Expected offset %d, got %" PRId64, 30 + i,
                             rko->rko_u.fetch.rkm.rkm_offset);
                rd_kafka_op_destroy(rko);
        }

        /* Verify MessageSet 5: 10 unsupported magic error ops (offsets 40-49)
         */
        RD_UT_SAY("Verifying MessageSet 5: Unsupported MagicByte errors");
        for (i = 0; i < 10; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(rko != NULL, "Expected magic error op %d of 10",
                             i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR,
                             "Expected CONSUMER_ERR, got %d", rko->rko_type);
                RD_UT_ASSERT(rko->rko_err == RD_KAFKA_RESP_ERR__NOT_IMPLEMENTED,
                             "Expected NOT_IMPLEMENTED, got %s",
                             rd_kafka_err2str(rko->rko_err));
                RD_UT_ASSERT(rko->rko_u.err.offset == 40 + i,
                             "Expected offset %d, got %" PRId64, 40 + i,
                             rko->rko_u.err.offset);
                RD_UT_ASSERT(rko->rko_u.err.rkm.rkm_u.consumer.ack_type ==
                                 RD_KAFKA_SHARE_INTERNAL_ACK_REJECT,
                             "Expected REJECT ack_type for unsupported magic");
                rd_kafka_op_destroy(rko);
        }

        /* Verify MessageSet 6: 10 successful FETCH ops (offsets 50-59) */
        RD_UT_SAY("Verifying MessageSet 6: Valid messages after magic error");
        for (i = 0; i < 10; i++) {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 1000, 0);
                RD_UT_ASSERT(
                    rko != NULL,
                    "Expected FETCH op %d of 10 after magic error, got timeout "
                    "(BUG: parser stopped!)",
                    i);
                RD_UT_ASSERT(rko->rko_type == RD_KAFKA_OP_FETCH,
                             "Expected FETCH op, got %d", rko->rko_type);
                RD_UT_ASSERT(rko->rko_u.fetch.rkm.rkm_offset == 50 + i,
                             "Expected offset %d, got %" PRId64, 50 + i,
                             rko->rko_u.fetch.rkm.rkm_offset);
                rd_kafka_op_destroy(rko);
        }

        /* Verify no extra ops */
        {
                rd_kafka_op_t *rko = rd_kafka_q_pop(response_q, 100, 0);
                RD_UT_ASSERT(rko == NULL, "Unexpected extra op");
        }

        RD_UT_SAY(
            "SUCCESS: All 6 MessageSets processed correctly (60 ops total)");

        rd_kafka_buf_destroy(rkbuf);
        rd_kafka_q_destroy_owner(response_q);
        rd_kafka_toppar_destroy(rktp);
        ut_destroy_share_consumer(rkshare);

        RD_UT_PASS();
}
#endif /* WITH_ZSTD */


/**
 * @brief Run all MessageSet error handling unit tests
 */
int rd_kafka_unittest_msgset_errors(void) {
        int fails = 0;

        /* Individual error type tests */
        fails += unittest_msgset_crc_error_share_consumer();
#if WITH_ZSTD
        fails += unittest_msgset_decompression_error_share_consumer();
#endif
        fails += unittest_msgset_unsupported_magic_share_consumer();

        /* Mixed scenario tests */
        fails += unittest_msgset_mixed_success_crc_success();
#if WITH_ZSTD
        fails += unittest_msgset_mixed_crc_success_decomp();
#endif
        fails += unittest_msgset_mixed_magic_success_crc_success();
        fails += unittest_msgset_all_success();
        fails += unittest_msgset_all_errors();

        /* Comprehensive test: all error types with valid messages */
#if WITH_ZSTD
        fails += unittest_msgset_all_error_types_with_valid();
#endif

        return fails;
}


/**
 * @name Unit tests for decompressing MessageSets
 * @{
 */

/** receive.message.max.bytes of the decompression unit tests */
#define UT_DECOMPRESS_MAX_SIZE 100000

typedef enum {
        UT_GZIP,
        UT_SNAPPY,      /**< Unframed */
        UT_SNAPPY_JAVA, /**< Snappy-java framing */
        UT_LZ4,         /**< Uncompressed size not in the frame */
        UT_LZ4_SIZED,   /**< Uncompressed size in the frame */
        UT_ZSTD,
} ut_codec_t;

static const char *ut_codec_names[] = {"gzip", "snappy",      "snappy-java",
                                       "lz4",  "lz4 (sized)", "zstd"};

static const int ut_codec_attrs[] = {
    RD_KAFKA_COMPRESSION_GZIP,   RD_KAFKA_COMPRESSION_SNAPPY,
    RD_KAFKA_COMPRESSION_SNAPPY, RD_KAFKA_COMPRESSION_LZ4,
    RD_KAFKA_COMPRESSION_LZ4,    RD_KAFKA_COMPRESSION_ZSTD};

/** @brief Write \p v to \p buf as a \p size bytes big-endian integer. */
static void ut_write_be(char *buf, int64_t v, int size) {
        uint64_t u = (uint64_t)v;
        int i;

        for (i = size - 1; i >= 0; i--, u >>= 8)
                buf[i] = (char)(u & 0xff);
}

/**
 * @brief Write a MsgVersion 1 Message with a null Key to \p buf.
 *
 * @returns the number of bytes written: 34 + \p value_len.
 */
static size_t ut_msg_v1_write(char *buf,
                              int64_t Offset,
                              int8_t Attributes,
                              const char *value,
                              size_t value_len) {
        size_t MessageSize = 4 + 1 + 1 + 8 + 4 + 4 + value_len;

        ut_write_be(buf, Offset, 8);
        ut_write_be(buf + 8, (int64_t)MessageSize, 4);
        buf[16] = 1; /* MagicByte */
        buf[17] = (char)Attributes;
        ut_write_be(buf + 18, 0, 8);  /* Timestamp */
        ut_write_be(buf + 26, -1, 4); /* Key */
        ut_write_be(buf + 30, (int64_t)value_len, 4);
        memcpy(buf + 34, value, value_len);
        /* The Crc covers the Message from its MagicByte */
        ut_write_be(buf + 12, rd_crc32(buf + 16, MessageSize - 4), 4);

        return 12 + MessageSize;
}

/**
 * @brief Write a MsgVersion 2 Record with a null Key and no Headers to
 *        \p buf, which must have room for 43 + \p value_len bytes.
 *
 * @returns the number of bytes written.
 */
static size_t ut_record_v2_write(char *buf,
                                 int32_t OffsetDelta,
                                 const char *value,
                                 size_t value_len) {
        char hdr[32];
        size_t hdrlen = 0;
        size_t of;

        hdr[hdrlen++] = 0;                                 /* Attributes */
        hdrlen += rd_uvarint_enc_i64(hdr + hdrlen, 10, 0); /* Timestamp */
        hdrlen += rd_uvarint_enc_i32(hdr + hdrlen, 10, OffsetDelta);
        hdr[hdrlen++] = 1; /* Key: null (zigzag -1) */
        hdrlen += rd_uvarint_enc_i64(hdr + hdrlen, 10, (int64_t)value_len);

        /* Length, then the Record, ending with a Headers count of 0 */
        of = rd_uvarint_enc_i64(buf, 10, (int64_t)(hdrlen + value_len + 1));
        memcpy(buf + of, hdr, hdrlen);
        of += hdrlen;
        memcpy(buf + of, value, value_len);
        of += value_len;
        buf[of++] = 0;

        return of;
}

/**
 * @returns what a compressed MessageSet of \p MsgVersion decompresses to:
 *          \p msgcnt uncompressed Messages (v1, at relative offsets 0..)
 *          or Records (v2), with Values of \p value_len bytes; and its
 *          size in \p sizep.
 */
static char *
ut_payload_new(int MsgVersion, int msgcnt, size_t value_len, size_t *sizep) {
        char *value = rd_malloc(value_len);
        char *buf   = rd_malloc((size_t)msgcnt * (43 + value_len));
        size_t of   = 0;
        int i;

        for (i = 0; i < msgcnt; i++) {
                memset(value, 'a' + (i % 26), value_len);
                if (MsgVersion == 1)
                        of += ut_msg_v1_write(buf + of, i, 0, value, value_len);
                else
                        of += ut_record_v2_write(buf + of, i, value, value_len);
        }

        rd_free(value);
        *sizep = of;
        return buf;
}

/**
 * @returns \p len bytes of \p in compressed as a producer would with
 *          \p codec, and the compressed size in \p sizep; or NULL if
 *          compression failed.
 */
static char *
ut_compress(ut_codec_t codec, const char *in, size_t len, size_t *sizep) {
        char *out = NULL;

        switch (codec) {
#if WITH_ZLIB
        case UT_GZIP: {
                z_stream strm = RD_ZERO_INIT;
                size_t outsize;
                int r;

                if (deflateInit2(&strm, Z_DEFAULT_COMPRESSION, Z_DEFLATED,
                                 15 + 16, 8, Z_DEFAULT_STRATEGY) != Z_OK)
                        return NULL;
                outsize        = deflateBound(&strm, (uLong)len);
                out            = rd_malloc(outsize);
                strm.next_in   = (unsigned char *)in;
                strm.avail_in  = (uInt)len;
                strm.next_out  = (unsigned char *)out;
                strm.avail_out = (uInt)outsize;
                r              = deflate(&strm, Z_FINISH);
                *sizep         = strm.total_out;
                deflateEnd(&strm);
                if (r != Z_STREAM_END) {
                        rd_free(out);
                        return NULL;
                }
        } break;
#endif

#if WITH_SNAPPY
        case UT_SNAPPY:
        case UT_SNAPPY_JAVA: {
                /* snappy-java: magic, version, compatible version, then
                 * chunks of at most 32 KiB, each its length and its
                 * Snappy data. */
                static const char snappy_java_hdr[16] = {
                    (char)0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0,
                    0,          0,   0,   1,   0,   0,   0,   1};
                rd_bool_t java = codec == UT_SNAPPY_JAVA;
                size_t chunk   = java ? 32 * 1024 : len;
                size_t of      = java ? 16 : 0;
                size_t in_of   = 0;
                struct snappy_env senv;

                out = rd_malloc(
                    of +
                    (len / (32 * 1024) + 1) *
                        (4 + rd_kafka_snappy_max_compressed_length(chunk)));
                if (java)
                        memcpy(out, snappy_java_hdr, 16);

                rd_kafka_snappy_init_env_sg(&senv, 1 /*iov enable*/);
                do {
                        size_t n            = RD_MIN(chunk, len - in_of);
                        struct iovec iov_in = {.iov_base = (void *)(in + in_of),
                                               .iov_len  = n};
                        struct iovec iov_out = {
                            .iov_base = out + of + (java ? 4 : 0),
                            .iov_len =
                                rd_kafka_snappy_max_compressed_length(n)};

                        if (rd_kafka_snappy_compress_iov(&senv, &iov_in, 1, n,
                                                         &iov_out)) {
                                rd_kafka_snappy_free_env(&senv);
                                rd_free(out);
                                return NULL;
                        }
                        if (java) {
                                ut_write_be(out + of, (int64_t)iov_out.iov_len,
                                            4);
                                of += 4;
                        }
                        of += iov_out.iov_len;
                        in_of += n;
                } while (in_of < len);
                rd_kafka_snappy_free_env(&senv);
                *sizep = of;
        } break;
#endif

        case UT_LZ4:
        case UT_LZ4_SIZED: {
                LZ4F_preferences_t prefs = {
                    .frameInfo = {.blockMode = LZ4F_blockIndependent}};
                size_t outsize;

                if (codec == UT_LZ4_SIZED)
                        prefs.frameInfo.contentSize = len;
                outsize = LZ4F_compressFrameBound(len, &prefs);
                out     = rd_malloc(outsize);
                *sizep  = LZ4F_compressFrame(out, outsize, in, len, &prefs);
                if (LZ4F_isError(*sizep)) {
                        rd_free(out);
                        return NULL;
                }
        } break;

#if WITH_ZSTD
        case UT_ZSTD:
                out = rd_malloc(ZSTD_compressBound(len));
                *sizep =
                    ZSTD_compress(out, ZSTD_compressBound(len), in, len, 1);
                if (ZSTD_isError(*sizep)) {
                        rd_free(out);
                        return NULL;
                }
                break;
#endif

        default:
                RD_NOTREACHED();
        }

        return out;
}

/**
 * @returns a compressed MessageSet of \p MsgVersion: a v1 Message or a v2
 *          RecordBatch with \p Attributes, \p msgcnt messages and
 *          \p z as its compressed Value or Records; its size in \p sizep.
 */
static char *ut_msgset_new(int MsgVersion,
                           int8_t Attributes,
                           int msgcnt,
                           const char *z,
                           size_t zsize,
                           size_t *sizep) {
        char *buf = rd_malloc(61 + zsize);

        if (MsgVersion == 1) {
                /* The Offset of the last inner Message */
                *sizep = ut_msg_v1_write(buf, msgcnt - 1, Attributes, z, zsize);
                return buf;
        }

        ut_write_be(buf, 0, 8);                         /* BaseOffset */
        ut_write_be(buf + 8, (int64_t)(49 + zsize), 4); /* Length */
        ut_write_be(buf + 12, 0, 4); /* PartitionLeaderEpoch */
        buf[16] = 2;                 /* MagicByte */
        ut_write_be(buf + 21, Attributes, 2);
        ut_write_be(buf + 23, msgcnt - 1, 4); /* LastOffsetDelta */
        ut_write_be(buf + 27, 0, 8);          /* BaseTimestamp */
        ut_write_be(buf + 35, 0, 8);          /* MaxTimestamp */
        ut_write_be(buf + 43, -1, 8);         /* ProducerId */
        ut_write_be(buf + 51, -1, 2);         /* ProducerEpoch */
        ut_write_be(buf + 53, -1, 4);         /* BaseSequence */
        ut_write_be(buf + 57, msgcnt, 4);     /* RecordCount */
        memcpy(buf + 61, z, zsize);
        /* The Crc (CRC-32C) covers the batch from its Attributes */
        ut_write_be(buf + 17, rd_crc32c(0, buf + 21, 40 + zsize), 4);

        *sizep = 61 + zsize;
        return buf;
}

/**
 * @brief Parse the MessageSet \p buf of \p size bytes (freed here) at the
 *        fetch position \p *fetch_offsetp, which returns the fetch
 *        position after it (NULL: no fetch position).
 *
 * @returns the number of messages on the partition's fetch queue, and the
 *          first error there in \p errp and its offset in \p err_offsetp
 *          (if not NULL).
 */
static int ut_msgset_parse0(rd_kafka_t *rk,
                            char *buf,
                            size_t size,
                            int64_t *fetch_offsetp,
                            rd_kafka_resp_err_t *errp,
                            int64_t *err_offsetp) {
        rd_kafka_topic_t *rkt   = rd_kafka_topic_new(rk, "ut_decompress", NULL);
        rd_kafka_toppar_t *rktp = rd_kafka_toppar_new(rkt, 0);
        struct rd_kafka_toppar_ver tver = {.rktp = rktp, .version = 1};
        rd_kafka_buf_t *rkbuf = rd_kafka_buf_new_shadow(buf, size, rd_free);
        rd_kafka_op_t *rko;
        int msgcnt = 0;

        if (fetch_offsetp)
                rktp->rktp_offsets.fetch_pos.offset = *fetch_offsetp;

        rkbuf->rkbuf_rkb = rd_kafka_broker_internal(rk);
        rd_kafka_msgset_parse(rkbuf, NULL, rktp, NULL, &tver);
        rd_kafka_buf_destroy(rkbuf);

        if (fetch_offsetp)
                *fetch_offsetp = rktp->rktp_offsets.fetch_pos.offset;

        *errp = RD_KAFKA_RESP_ERR_NO_ERROR;
        while ((rko = rd_kafka_q_pop(rktp->rktp_fetchq, RD_POLL_NOWAIT, 0))) {
                if (rko->rko_type == RD_KAFKA_OP_FETCH)
                        msgcnt++;
                else if (rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR && !*errp) {
                        *errp = rko->rko_err;
                        if (err_offsetp)
                                *err_offsetp = rko->rko_u.err.offset;
                }
                rd_kafka_op_destroy(rko);
        }

        rd_kafka_toppar_destroy(rktp);
        rd_kafka_topic_destroy(rkt);

        return msgcnt;
}

/**
 * @brief Parse the MessageSet \p buf of \p size bytes (freed here).
 *
 * @returns the number of messages on the partition's fetch queue, and the
 *          first error there in \p errp.
 */
static int ut_msgset_parse(rd_kafka_t *rk,
                           char *buf,
                           size_t size,
                           rd_kafka_resp_err_t *errp) {
        return ut_msgset_parse0(rk, buf, size, NULL, errp, NULL);
}

/**
 * @returns the bytes that one Message, or Record, of \p MsgVersion adds to
 *          its Value of about UT_DECOMPRESS_MAX_SIZE bytes in a decompressed
 *          MessageSet (v1: 34; v2: fewer, its lengths being varints).
 */
static size_t ut_payload_overhead(int MsgVersion) {
        size_t value_len = UT_DECOMPRESS_MAX_SIZE - 100;
        size_t size;

        rd_free(ut_payload_new(MsgVersion, 1, value_len, &size));
        return size - value_len;
}

/**
 * @brief A compressed MessageSet is read when it decompresses to at most
 *        receive.message.max.bytes, and refused when it decompresses to
 *        more, as a message too large to fetch is (MSG_SIZE_TOO_LARGE).
 */
static int ut_decompress_max_size(rd_kafka_t *rk, ut_codec_t codec) {
        int MsgVersion;
        int i;

        RD_UT_BEGIN();

        for (MsgVersion = 1; MsgVersion <= 2; MsgVersion++) {
                /* Within the limit, at it and one byte beyond it, and far
                 * beyond it. */
                size_t at_limit =
                    UT_DECOMPRESS_MAX_SIZE - ut_payload_overhead(MsgVersion);
                struct {
                        int msgcnt;
                        size_t value_len;
                } cases[4] = {{10, 1000}, {1, 0}, {1, 0}, {200, 1000}};

                cases[1].value_len = at_limit;
                cases[2].value_len = at_limit + 1;

                for (i = 0; i < (int)RD_ARRAYSIZE(cases); i++) {
                        int msgcnt = cases[i].msgcnt;
                        rd_kafka_resp_err_t err;
                        size_t size, zsize, msgset_size;
                        char *payload, *z, *msgset;
                        int got;

                        payload = ut_payload_new(MsgVersion, msgcnt,
                                                 cases[i].value_len, &size);
                        RD_UT_ASSERT(cases[i].value_len != at_limit ||
                                         size == UT_DECOMPRESS_MAX_SIZE,
                                     "v%d: %" PRIusz
                                     " bytes, expected the limit",
                                     MsgVersion, size);
                        RD_UT_ASSERT(cases[i].value_len != at_limit + 1 ||
                                         size == UT_DECOMPRESS_MAX_SIZE + 1,
                                     "v%d: %" PRIusz
                                     " bytes, expected one byte beyond the "
                                     "limit",
                                     MsgVersion, size);
                        z = ut_compress(codec, payload, size, &zsize);
                        RD_UT_ASSERT(z, "%s: compression failed",
                                     ut_codec_names[codec]);
                        RD_UT_ASSERT(zsize < UT_DECOMPRESS_MAX_SIZE / 4,
                                     "%s: %" PRIusz " compressed bytes",
                                     ut_codec_names[codec], zsize);

                        msgset =
                            ut_msgset_new(MsgVersion, ut_codec_attrs[codec],
                                          msgcnt, z, zsize, &msgset_size);
                        got = ut_msgset_parse(rk, msgset, msgset_size, &err);

                        if (size <= UT_DECOMPRESS_MAX_SIZE)
                                RD_UT_ASSERT(got == msgcnt && !err,
                                             "%s v%d: %" PRIusz
                                             " bytes: expected %d messages, "
                                             "got %d and error %s",
                                             ut_codec_names[codec], MsgVersion,
                                             size, msgcnt, got,
                                             rd_kafka_err2name(err));
                        else
                                RD_UT_ASSERT(
                                    got == 0 &&
                                        err ==
                                            RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE,
                                    "%s v%d: %" PRIusz
                                    " bytes: expected MSG_SIZE_TOO_LARGE, "
                                    "got %d messages and error %s",
                                    ut_codec_names[codec], MsgVersion, size,
                                    got, rd_kafka_err2name(err));

                        rd_free(z);
                        rd_free(payload);
                }
        }

        RD_UT_PASS();
}

#if WITH_ZLIB
/**
 * @brief A gzip stream that ends early is refused.
 */
static int ut_decompress_gzip_truncated(rd_kafka_t *rk) {
        size_t size, zsize, msgset_size;
        char *payload, *z, *msgset;
        rd_kafka_resp_err_t err;
        int got;

        RD_UT_BEGIN();

        payload = ut_payload_new(1, 10, 1000, &size);
        z       = ut_compress(UT_GZIP, payload, size, &zsize);
        RD_UT_ASSERT(z, "compression failed");

        msgset = ut_msgset_new(1, RD_KAFKA_COMPRESSION_GZIP, 10, z, zsize / 2,
                               &msgset_size);
        got    = ut_msgset_parse(rk, msgset, msgset_size, &err);
        RD_UT_ASSERT(got == 0 && err == RD_KAFKA_RESP_ERR__BAD_COMPRESSION,
                     "expected _BAD_COMPRESSION, got %d messages and error %s",
                     got, rd_kafka_err2name(err));

        rd_free(z);
        rd_free(payload);

        RD_UT_PASS();
}
#endif

/**
 * @brief A compressed MessageSet that decompresses to nothing is refused.
 */
static int ut_decompress_empty(rd_kafka_t *rk, ut_codec_t codec) {
        size_t zsize, msgset_size;
        char *z, *msgset;
        rd_kafka_resp_err_t err;
        int got;

        RD_UT_BEGIN();

        z = ut_compress(codec, "", 0, &zsize);
        RD_UT_ASSERT(z, "%s: compression failed", ut_codec_names[codec]);

        msgset =
            ut_msgset_new(1, ut_codec_attrs[codec], 1, z, zsize, &msgset_size);
        got = ut_msgset_parse(rk, msgset, msgset_size, &err);
        RD_UT_ASSERT(got == 0 && err == RD_KAFKA_RESP_ERR__BAD_MSG,
                     "%s: expected _BAD_MSG, got %d messages and error %s",
                     ut_codec_names[codec], got, rd_kafka_err2name(err));

        rd_free(z);

        RD_UT_PASS();
}

/**
 * @brief An LZ4 frame that decompresses to receive.message.max.bytes is
 *        read also when the block that fills the output is followed by one
 *        that decompresses to nothing.
 */
static int ut_decompress_lz4_empty_block(rd_kafka_t *rk) {
        /* A compressed block of one byte (a token with no literals and no
         * match), then the EndMark */
        static const char tail[] = {1, 0, 0, 0, 0, 0, 0, 0, 0};
        ut_codec_t codec;

        RD_UT_BEGIN();

        for (codec = UT_LZ4; codec <= UT_LZ4_SIZED; codec++) {
                size_t size, zsize, msgset_size;
                char *payload, *z, *msgset;
                rd_kafka_resp_err_t err;
                int got;

                payload =
                    ut_payload_new(1, 1, UT_DECOMPRESS_MAX_SIZE - 34, &size);
                z = ut_compress(codec, payload, size, &zsize);
                RD_UT_ASSERT(z, "%s: compression failed",
                             ut_codec_names[codec]);

                /* Replace the EndMark (no content checksum) */
                z = rd_realloc(z, zsize - 4 + sizeof(tail));
                memcpy(z + zsize - 4, tail, sizeof(tail));
                zsize += sizeof(tail) - 4;

                msgset = ut_msgset_new(1, ut_codec_attrs[codec], 1, z, zsize,
                                       &msgset_size);
                got    = ut_msgset_parse(rk, msgset, msgset_size, &err);
                RD_UT_ASSERT(got == 1 && !err,
                             "%s: expected 1 message, got %d and error %s",
                             ut_codec_names[codec], got,
                             rd_kafka_err2name(err));

                rd_free(z);
                rd_free(payload);
        }

        RD_UT_PASS();
}

/**
 * @returns the offset in the LZ4 frame \p z (no block or content
 *          checksums) where its first block ends.
 */
static size_t ut_lz4_first_block_end(const char *z) {
        const unsigned char *u = (const unsigned char *)z;
        /* Magic, FLG, BD, the content size if FLG has it, and HC */
        size_t of = 4 + 2 + ((u[4] & 0x08) ? 8 : 0) + 1;
        /* The block size, little-endian, without its uncompressed flag */
        size_t block_size =
            ((size_t)u[of] | (size_t)u[of + 1] << 8 | (size_t)u[of + 2] << 16 |
             (size_t)(u[of + 3] & 0x7f) << 24);

        return of + 4 + block_size;
}

/**
 * @brief An LZ4 frame that ends early is refused, wherever it ends: after
 *        its first block, in the middle, or right before its EndMark.
 */
static int ut_decompress_lz4_truncated(rd_kafka_t *rk) {
        ut_codec_t codec;
        int MsgVersion;
        int cut;

        RD_UT_BEGIN();

        for (codec = UT_LZ4; codec <= UT_LZ4_SIZED; codec++) {
                for (MsgVersion = 1; MsgVersion <= 2; MsgVersion++) {
                        for (cut = 0; cut < 3; cut++) {
                                size_t size, zsize, cut_size, msgset_size;
                                char *payload, *z, *msgset;
                                rd_kafka_resp_err_t err;
                                int got;

                                /* 80 Messages of 1000 bytes: two blocks of
                                 * at most 64 KiB */
                                payload =
                                    ut_payload_new(MsgVersion, 80, 1000, &size);
                                z = ut_compress(codec, payload, size, &zsize);
                                RD_UT_ASSERT(z, "%s: compression failed",
                                             ut_codec_names[codec]);
                                RD_UT_ASSERT(ut_lz4_first_block_end(z) <
                                                 zsize - 4,
                                             "%s: expected two blocks",
                                             ut_codec_names[codec]);

                                if (cut == 0)
                                        cut_size = ut_lz4_first_block_end(z);
                                else if (cut == 1)
                                        cut_size = zsize / 2;
                                else
                                        cut_size = zsize - 4;

                                msgset = ut_msgset_new(
                                    MsgVersion, ut_codec_attrs[codec], 80, z,
                                    cut_size, &msgset_size);
                                got = ut_msgset_parse(rk, msgset, msgset_size,
                                                      &err);
                                RD_UT_ASSERT(
                                    got == 0 &&
                                        err ==
                                            RD_KAFKA_RESP_ERR__BAD_COMPRESSION,
                                    "%s v%d: %" PRIusz " of %" PRIusz
                                    " bytes: expected _BAD_COMPRESSION, got "
                                    "%d messages and error %s",
                                    ut_codec_names[codec], MsgVersion, cut_size,
                                    zsize, got, rd_kafka_err2name(err));

                                rd_free(z);
                                rd_free(payload);
                        }
                }
        }

        RD_UT_PASS();
}

#if WITH_ZSTD
/**
 * @brief A ZSTD frame without a declared content size whose output fits
 *        within receive.message.max.bytes, but whose buffer-growth guesses
 *        overshoot the limit, must not report MSG_SIZE_TOO_LARGE (it is
 *        read once the buffer growth stops at the limit: #5261, #5596).
 */
static int ut_decompress_zstd_unknown_size(rd_kafka_t *rk) {
        size_t value_len = 80000;
        char *value      = rd_malloc(value_len);
        char *payload    = rd_malloc(43 + value_len);
        size_t payload_size;
        ZSTD_CStream *cctx;
        size_t zcap, zsize, msgset_size;
        char *z, *msgset;
        ZSTD_inBuffer zin;
        ZSTD_outBuffer zout;
        size_t r;
        rd_kafka_resp_err_t err;
        uint32_t state = 0x12345678u;
        size_t i;
        int got;

        RD_UT_BEGIN();

        /* ~1,000 incompressible bytes + 79,000 compressible bytes: total
         * decompressed size is ~80 KB (within UT_DECOMPRESS_MAX_SIZE), while
         * compressed size is ~1,000 bytes so zstd's 3x buffer growth jumps
         * from ~54 KB past 100 KB without proving the limit was exceeded. */
        for (i = 0; i < 1000; i++) {
                state    = state * 1664525u + 1013904223u;
                value[i] = (char)(state >> 24);
        }
        memset(value + 1000, 'a', value_len - 1000);
        payload_size = ut_record_v2_write(payload, 0, value, value_len);
        rd_free(value);

        cctx = ZSTD_createCStream();
        RD_UT_ASSERT(cctx, "ZSTD_createCStream failed");
        r = ZSTD_initCStream(cctx, 1);
        RD_UT_ASSERT(!ZSTD_isError(r), "ZSTD_initCStream failed: %s",
                     ZSTD_getErrorName(r));

        zcap      = ZSTD_compressBound(payload_size);
        z         = rd_malloc(zcap);
        zin.src   = payload;
        zin.size  = payload_size;
        zin.pos   = 0;
        zout.dst  = z;
        zout.size = zcap;
        zout.pos  = 0;
        while (zin.pos < zin.size) {
                r = ZSTD_compressStream(cctx, &zout, &zin);
                RD_UT_ASSERT(!ZSTD_isError(r), "ZSTD_compressStream: %s",
                             ZSTD_getErrorName(r));
        }
        r = ZSTD_endStream(cctx, &zout);
        RD_UT_ASSERT(!ZSTD_isError(r) && r == 0, "ZSTD_endStream: %s",
                     ZSTD_getErrorName(r));
        zsize = zout.pos;
        ZSTD_freeCStream(cctx);
        rd_free(payload);

        RD_UT_ASSERT(ZSTD_getFrameContentSize(z, zsize) ==
                         ZSTD_CONTENTSIZE_UNKNOWN,
                     "expected ZSTD frame with unknown content size");
        RD_UT_ASSERT(zsize >= 700 && zsize <= 1200,
                     "expected ~1,000 compressed bytes, got %" PRIusz, zsize);

        msgset = ut_msgset_new(2, RD_KAFKA_COMPRESSION_ZSTD, 1, z, zsize,
                               &msgset_size);
        got    = ut_msgset_parse(rk, msgset, msgset_size, &err);
        RD_UT_ASSERT(err != RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE,
                     "unknown-size zstd within limit: expected no "
                     "MSG_SIZE_TOO_LARGE, got %d messages and error %s",
                     got, rd_kafka_err2name(err));

        rd_free(z);

        RD_UT_PASS();
}
#endif

/**
 * @brief A partition's compressed MessageSets in one response are read until
 *        they have decompressed to receive.message.max.bytes in all: the rest
 *        are left to the next Fetch request, which starts at the first of
 *        them, without an error.
 */
static int ut_decompress_response_max_size(rd_kafka_t *rk, ut_codec_t codec) {
        int MsgVersion;

        RD_UT_BEGIN();

        for (MsgVersion = 1; MsgVersion <= 2; MsgVersion++) {
                /* Four MessageSets of 10 Messages at offsets 0.., 10.., 20..
                 * and 30.., each decompressing to 60% of the limit: the
                 * first two are read from the first response, the other two
                 * from the second (a refetch, at the next offset). */
                static const int64_t fetch_offsets[] = {0, 20, 40};
                char *buf                            = NULL;
                size_t buf_size                      = 0;
                int i;

                for (i = 0; i < 4; i++) {
                        size_t size, zsize, msgset_size;
                        char *payload, *z, *msgset;

                        payload = ut_payload_new(MsgVersion, 10, 5900, &size);
                        RD_UT_ASSERT(size > UT_DECOMPRESS_MAX_SIZE / 2 &&
                                         size < UT_DECOMPRESS_MAX_SIZE,
                                     "v%d: %" PRIusz " bytes", MsgVersion,
                                     size);
                        z = ut_compress(codec, payload, size, &zsize);
                        RD_UT_ASSERT(z, "%s: compression failed",
                                     ut_codec_names[codec]);
                        msgset =
                            ut_msgset_new(MsgVersion, ut_codec_attrs[codec], 10,
                                          z, zsize, &msgset_size);
                        /* v1: the Offset of the last inner Message,
                         * v2: the BaseOffset */
                        ut_write_be(msgset, i * 10 + (MsgVersion == 1 ? 9 : 0),
                                    8);

                        buf = rd_realloc(buf, buf_size + msgset_size);
                        memcpy(buf + buf_size, msgset, msgset_size);
                        buf_size += msgset_size;

                        rd_free(msgset);
                        rd_free(z);
                        rd_free(payload);
                }

                for (i = 0; i < 2; i++) {
                        int64_t fetch_offset = fetch_offsets[i];
                        rd_kafka_resp_err_t err;
                        char *response = rd_malloc(buf_size);
                        int got;

                        memcpy(response, buf, buf_size);
                        got = ut_msgset_parse0(rk, response, buf_size,
                                               &fetch_offset, &err, NULL);
                        RD_UT_ASSERT(got == 20 && !err &&
                                         fetch_offset == fetch_offsets[i + 1],
                                     "%s v%d: fetch offset %" PRId64
                                     ": expected 20 messages, no error and "
                                     "fetch offset %" PRId64
                                     ", got %d messages, error %s and fetch "
                                     "offset %" PRId64,
                                     ut_codec_names[codec], MsgVersion,
                                     fetch_offsets[i], fetch_offsets[i + 1],
                                     got, rd_kafka_err2name(err), fetch_offset);
                }

                rd_free(buf);
        }

        RD_UT_PASS();
}

/**
 * @brief For a share consumer, a compressed RecordBatch that decompresses to
 *        nothing is rejected, not released for another consumer to retry:
 *        no consumer can read it.
 */
static int ut_decompress_empty_share(void) {
        rd_kafka_share_t *rkshare = ut_create_test_share_consumer();
        rd_kafka_topic_t *rkt;
        rd_kafka_toppar_t *rktp;
        struct rd_kafka_toppar_ver tver = {.version = 0};
        rd_kafka_q_t *response_q;
        rd_kafka_buf_t *rkbuf;
        rd_kafka_op_t *rko;
        size_t zsize, msgset_size;
        char *z, *msgset;
        int64_t offset;

        RD_UT_BEGIN();

        RD_UT_ASSERT(rkshare, "Failed to create share consumer");
        rkt  = rd_kafka_topic_new(rkshare->rkshare_rk, "ut_decompress_share",
                                  NULL);
        rktp = rd_kafka_toppar_new(rkt, 0);
        tver.rktp  = rktp;
        response_q = rd_kafka_q_new(rkshare->rkshare_rk);

        /* A RecordBatch at offsets 0..2 whose LZ4 frame holds no Records */
        z = ut_compress(UT_LZ4_SIZED, "", 0, &zsize);
        RD_UT_ASSERT(z, "compression failed");
        msgset = ut_msgset_new(2, RD_KAFKA_COMPRESSION_LZ4, 3, z, zsize,
                               &msgset_size);
        rkbuf  = rd_kafka_buf_new_shadow(msgset, msgset_size, rd_free);
        rkbuf->rkbuf_rkb = rd_kafka_broker_internal(rkshare->rkshare_rk);

        rd_kafka_share_msgset_parse(rkbuf, rktp, NULL, &tver, response_q);

        for (offset = 0; offset <= 2; offset++) {
                rko = rd_kafka_q_pop(response_q, RD_POLL_NOWAIT, 0);
                RD_UT_ASSERT(
                    rko && rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR &&
                        rko->rko_err == RD_KAFKA_RESP_ERR__BAD_MSG &&
                        rko->rko_u.err.offset == offset &&
                        rko->rko_u.err.rkm.rkm_u.consumer.ack_type ==
                            RD_KAFKA_SHARE_INTERNAL_ACK_REJECT,
                    "expected a _BAD_MSG error op with REJECT at offset "
                    "%" PRId64,
                    offset);
                rd_kafka_op_destroy(rko);
        }

        rko = rd_kafka_q_pop(response_q, RD_POLL_NOWAIT, 0);
        RD_UT_ASSERT(!rko, "unexpected extra op on share response queue");

        rd_free(z);
        rd_kafka_buf_destroy(rkbuf);
        rd_kafka_q_destroy_owner(response_q);
        rd_kafka_toppar_destroy(rktp);
        rd_kafka_topic_destroy(rkt);
        ut_destroy_share_consumer(rkshare);

        RD_UT_PASS();
}

/**
 * @brief A compressed Message or RecordBatch inside a compressed MessageSet
 *        refuses the whole outer Message, at any fetch position: an
 *        uncompressed Message or RecordBatch read before it is not delivered,
 *        the error is at the outer Message's offset, and the fetch position
 *        does not move.
 */
static int ut_decompress_nested(rd_kafka_t *rk) {
        static const int64_t fetch_offsets[] = {0, 100};
        int LeadingVersion;
        int NestedVersion;
        int i;

        RD_UT_BEGIN();

        for (LeadingVersion = 1; LeadingVersion <= 2; LeadingVersion++) {
                for (NestedVersion = 1; NestedVersion <= 2; NestedVersion++) {
                        for (i = 0; i < (int)RD_ARRAYSIZE(fetch_offsets); i++) {
                                size_t size, zsize, nested_size, lead_size,
                                    inner_size, zinner_size, msgset_size;
                                char *payload, *z, *nested, *lead, *inner,
                                    *zinner, *msgset;
                                int64_t fetch_offset = fetch_offsets[i];
                                int64_t err_offset   = -1;
                                rd_kafka_resp_err_t err;
                                int got;

                                /* An LZ4 compressed Message (v1) or RecordBatch
                                 * (v2) of 10 messages, at relative offset 1 ...
                                 */
                                payload = ut_payload_new(NestedVersion, 10, 100,
                                                         &size);
                                z = ut_compress(UT_LZ4, payload, size, &zsize);
                                RD_UT_ASSERT(z, "compression failed");
                                nested = ut_msgset_new(
                                    NestedVersion, RD_KAFKA_COMPRESSION_LZ4, 10,
                                    z, zsize, &nested_size);
                                ut_write_be(nested, 1,
                                            8); /* Offset, BaseOffset */

                                /* ... after an uncompressed Message (v1,
                                 * relative offset 0) or RecordBatch (v2,
                                 * BaseOffset 200), in the inner MessageSet of
                                 * an LZ4 compressed Message at offset 101. */
                                if (LeadingVersion == 1) {
                                        lead = rd_malloc(35);
                                        lead_size =
                                            ut_msg_v1_write(lead, 0, 0, "a", 1);
                                } else {
                                        size_t rec_size;
                                        char *rec =
                                            ut_payload_new(2, 1, 1, &rec_size);
                                        lead = ut_msgset_new(
                                            2, 0, 1, rec, rec_size, &lead_size);
                                        ut_write_be(lead, 200,
                                                    8); /* BaseOffset */
                                        rd_free(rec);
                                }

                                inner = rd_malloc(lead_size + nested_size);
                                memcpy(inner, lead, lead_size);
                                memcpy(inner + lead_size, nested, nested_size);
                                inner_size = lead_size + nested_size;
                                zinner = ut_compress(UT_LZ4, inner, inner_size,
                                                     &zinner_size);
                                RD_UT_ASSERT(zinner, "compression failed");
                                msgset      = rd_malloc(34 + zinner_size);
                                msgset_size = ut_msg_v1_write(
                                    msgset, 101, RD_KAFKA_COMPRESSION_LZ4,
                                    zinner, zinner_size);

                                got = ut_msgset_parse0(rk, msgset, msgset_size,
                                                       &fetch_offset, &err,
                                                       &err_offset);
                                RD_UT_ASSERT(
                                    got == 0 &&
                                        err == RD_KAFKA_RESP_ERR__BAD_MSG &&
                                        err_offset == 101 &&
                                        fetch_offset == fetch_offsets[i],
                                    "lead v%d + nested v%d at fetch offset "
                                    "%" PRId64
                                    ": expected _BAD_MSG at offset 101, no "
                                    "messages and the same fetch offset, got "
                                    "%d messages, error %s at offset %" PRId64
                                    " and fetch offset %" PRId64,
                                    LeadingVersion, NestedVersion,
                                    fetch_offsets[i], got,
                                    rd_kafka_err2name(err), err_offset,
                                    fetch_offset);

                                rd_free(zinner);
                                rd_free(inner);
                                rd_free(lead);
                                rd_free(nested);
                                rd_free(z);
                                rd_free(payload);
                        }
                }
        }

        RD_UT_PASS();
}

/**
 * @brief For a share consumer, a nested compressed MessageSet in a legacy
 *        wrapper queues the error and stops the inner reader, while returning
 *        no error so the remaining MessageSets and ShareFetch response still
 *        proceed.
 */
static int ut_decompress_nested_share(void) {
        rd_kafka_share_t *rkshare = ut_create_test_share_consumer();
        rd_kafka_topic_t *rkt;
        rd_kafka_toppar_t *rktp;
        struct rd_kafka_toppar_ver tver = {.version = 0};
        rd_kafka_q_t *response_q;
        rd_kafka_buf_t *rkbuf;
        rd_kafka_resp_err_t parse_err;
        rd_kafka_op_t *rko;
        size_t size, zsize, nested_size, inner_size, zinner_size, first_size,
            second_size, msgset_size;
        char *payload, *z, *nested, *inner, *zinner, *msgset;

        RD_UT_BEGIN();

        RD_UT_ASSERT(rkshare, "Failed to create share consumer");

        rkt  = rd_kafka_topic_new(rkshare->rkshare_rk, "ut_decompress_share",
                                  NULL);
        rktp = rd_kafka_toppar_new(rkt, 0);
        tver.rktp  = rktp;
        response_q = rd_kafka_q_new(rkshare->rkshare_rk);

        /* An outer compressed v1 Message (offset 101) containing an
         * uncompressed inner Message followed by a nested compressed one,
         * followed by a valid uncompressed Message at offset 102. */
        payload = ut_payload_new(1, 2, 16, &size);
        z       = ut_compress(UT_LZ4, payload, size, &zsize);
        RD_UT_ASSERT(z, "compression failed");
        nested = ut_msgset_new(1, RD_KAFKA_COMPRESSION_LZ4, 2, z, zsize,
                               &nested_size);
        ut_write_be(nested, 1, 8);

        inner      = rd_malloc(35 + nested_size);
        inner_size = ut_msg_v1_write(inner, 0, 0, "a", 1);
        memcpy(inner + inner_size, nested, nested_size);
        inner_size += nested_size;
        zinner = ut_compress(UT_LZ4, inner, inner_size, &zinner_size);
        RD_UT_ASSERT(zinner, "compression failed");

        first_size  = 34 + zinner_size;
        second_size = 34 + 2;
        msgset_size = first_size + second_size;
        msgset      = rd_malloc(msgset_size);
        ut_msg_v1_write(msgset, 101, RD_KAFKA_COMPRESSION_LZ4, zinner,
                        zinner_size);
        ut_msg_v1_write(msgset + first_size, 102, 0, "ok", 2);

        rkbuf = rd_kafka_buf_new_shadow(msgset, msgset_size, rd_free);
        rkbuf->rkbuf_rkb = rd_kafka_broker_internal(rkshare->rkshare_rk);

        parse_err =
            rd_kafka_share_msgset_parse(rkbuf, rktp, NULL, &tver, response_q);
        RD_UT_ASSERT(parse_err == RD_KAFKA_RESP_ERR_NO_ERROR,
                     "expected NO_ERROR from share msgset parse, got %s",
                     rd_kafka_err2name(parse_err));

        rko = rd_kafka_q_pop(response_q, RD_POLL_NOWAIT, 0);
        RD_UT_ASSERT(rko && rko->rko_type == RD_KAFKA_OP_CONSUMER_ERR &&
                         rko->rko_err == RD_KAFKA_RESP_ERR__BAD_MSG &&
                         rko->rko_u.err.offset == 101,
                     "expected _BAD_MSG error op at offset 101");
        rd_kafka_op_destroy(rko);

        rko = rd_kafka_q_pop(response_q, RD_POLL_NOWAIT, 0);
        RD_UT_ASSERT(rko && rko->rko_type == RD_KAFKA_OP_FETCH &&
                         rko->rko_u.fetch.rkm.rkm_offset == 102,
                     "expected following message at offset 102");
        rd_kafka_op_destroy(rko);

        rko = rd_kafka_q_pop(response_q, RD_POLL_NOWAIT, 0);
        RD_UT_ASSERT(!rko, "unexpected extra op on share response queue");

        rd_free(zinner);
        rd_free(inner);
        rd_free(nested);
        rd_free(z);
        rd_free(payload);

        rd_kafka_buf_destroy(rkbuf);
        rd_kafka_q_destroy_owner(response_q);
        rd_kafka_toppar_destroy(rktp);
        rd_kafka_topic_destroy(rkt);
        ut_destroy_share_consumer(rkshare);

        RD_UT_PASS();
}

/**
 * @brief Unit tests for decompressing MessageSets.
 */
int rd_kafka_unittest_msgset_decompress(void) {
        rd_kafka_conf_t *conf = rd_kafka_conf_new();
        char max_size[16];
        char errstr[256];
        rd_kafka_t *rk;
        int fails = 0;

        /* The smallest message.max.bytes and fetch.max.bytes let
         * receive.message.max.bytes be small. */
        rd_snprintf(max_size, sizeof(max_size), "%d", UT_DECOMPRESS_MAX_SIZE);
        if (rd_kafka_conf_set(conf, "message.max.bytes", "1000", errstr,
                              sizeof(errstr)) ||
            rd_kafka_conf_set(conf, "fetch.max.bytes", "1000", errstr,
                              sizeof(errstr)) ||
            rd_kafka_conf_set(conf, "receive.message.max.bytes", max_size,
                              errstr, sizeof(errstr)))
                RD_UT_FAIL("%s", errstr);
        rk = rd_kafka_new(RD_KAFKA_CONSUMER, conf, errstr, sizeof(errstr));
        RD_UT_ASSERT(rk, "%s", errstr);

#if WITH_ZLIB
        fails += ut_decompress_max_size(rk, UT_GZIP);
        fails += ut_decompress_response_max_size(rk, UT_GZIP);
        fails += ut_decompress_gzip_truncated(rk);
        fails += ut_decompress_empty(rk, UT_GZIP);
#endif
#if WITH_SNAPPY
        fails += ut_decompress_max_size(rk, UT_SNAPPY);
        fails += ut_decompress_max_size(rk, UT_SNAPPY_JAVA);
        fails += ut_decompress_response_max_size(rk, UT_SNAPPY);
        fails += ut_decompress_empty(rk, UT_SNAPPY);
#endif
        fails += ut_decompress_max_size(rk, UT_LZ4);
        fails += ut_decompress_max_size(rk, UT_LZ4_SIZED);
        fails += ut_decompress_response_max_size(rk, UT_LZ4);
        fails += ut_decompress_empty(rk, UT_LZ4_SIZED);
        fails += ut_decompress_lz4_empty_block(rk);
        fails += ut_decompress_lz4_truncated(rk);
#if WITH_ZSTD
        fails += ut_decompress_max_size(rk, UT_ZSTD);
        fails += ut_decompress_response_max_size(rk, UT_ZSTD);
        fails += ut_decompress_empty(rk, UT_ZSTD);
        fails += ut_decompress_zstd_unknown_size(rk);
#endif
        fails += ut_decompress_empty_share();
        fails += ut_decompress_nested(rk);
        fails += ut_decompress_nested_share();

        rd_kafka_destroy(rk);

        return fails;
}

/**@}*/
