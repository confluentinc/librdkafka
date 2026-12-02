/*
 * librdkafka - Apache Kafka C library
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

#include "../src/rdkafka_proto.h"

/**
 * @name seek() while the ListOffsets request of an assign() is in flight.
 *
 * A seek() to an absolute offset that lands while the ListOffsets request
 * of an assign(OFFSET_END) is in flight makes the response to that request
 * outdated. The outdated response must not trigger a new offset query:
 * that query looks up the assign() offset again and moves the fetch position
 * from the seek() offset to the end of the log, so the messages in between
 * are never delivered. See #5698.
 */


static rd_bool_t is_list_offsets_request(rd_kafka_mock_request_t *request,
                                         void *opaque) {
        return rd_kafka_mock_request_api_key(request) == RD_KAFKAP_ListOffsets;
}


static void do_test_seek_during_list_offsets(void) {
        const char *topic          = test_mk_topic_name(__FUNCTION__, 1);
        const int msgcnt           = 10;
        const int64_t seek_offset  = 5;
        const int list_offsets_rtt = 2000;
        uint64_t testid            = test_id_generate();
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        rd_kafka_conf_t *conf;
        rd_kafka_t *c;
        rd_kafka_topic_partition_list_t *parts;
        rd_kafka_error_t *error;
        size_t list_offsets_cnt;
        int64_t exp_offset;

        SUB_TEST_QUICK();

        mcluster = test_mock_cluster_new(1, &bootstraps);
        rd_kafka_mock_topic_create(mcluster, topic, 1, 1);

        /* One message per batch: the mock broker returns at most one batch
         * per partition in a Fetch response. */
        test_produce_msgs_easy_v(topic, testid, 0, 0, msgcnt, 10,
                                 "bootstrap.servers", bootstraps,
                                 "batch.num.messages", "1", NULL);

        /* Delay the response to the consumer's ListOffsets request so that
         * the seek() below lands while the request is in flight. */
        rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 1, RD_KAFKAP_ListOffsets, 1, RD_KAFKA_RESP_ERR_NO_ERROR,
            list_offsets_rtt);
        rd_kafka_mock_start_request_tracking(mcluster);

        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "enable.auto.commit", "false");
        test_conf_set(conf, "enable.partition.eof", "false");
        /* Don't prefetch messages while the application isn't polling,
         * so that moving the fetch position skips messages. */
        test_conf_set(conf, "queued.min.messages", "1");
        test_conf_set(conf, "fetch.queue.backoff.ms", "10");

        c = test_create_consumer(topic, NULL, conf, NULL);

        test_consumer_assign_partition("ASSIGN", c, topic, 0,
                                       RD_KAFKA_OFFSET_END);

        /* Wait for the ListOffsets(END) request: its response is delayed. */
        test_mock_wait_matching_requests(mcluster, 1, 0,
                                         is_list_offsets_request, NULL);

        TEST_SAY("Seeking to offset %" PRId64
                 " while the ListOffsets request is in flight\n",
                 seek_offset);
        parts = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(parts, topic, 0)->offset =
            seek_offset;
        error = rd_kafka_seek_partitions(c, parts, tmout_multip(5000));
        TEST_ASSERT(!error, "seek_partitions() failed: %s",
                    rd_kafka_error_string(error));
        TEST_ASSERT(!parts->elems[0].err, "seek() failed: %s",
                    rd_kafka_err2str(parts->elems[0].err));
        rd_kafka_topic_partition_list_destroy(parts);

        /* Wait for the outdated ListOffsets response to arrive, plus the
         * 500 ms offset query retry backoff, plus a margin. */
        rd_usleep(tmout_multip(list_offsets_rtt + 1500) * 1000, 0);

        /* Every message from the seek() offset must be delivered. */
        for (exp_offset = seek_offset; exp_offset < msgcnt; exp_offset++) {
                rd_kafka_message_t *rkmessage =
                    rd_kafka_consumer_poll(c, tmout_multip(5000));

                TEST_ASSERT(rkmessage,
                            "Expected message at offset %" PRId64
                            " after seek(), got none",
                            exp_offset);
                TEST_ASSERT(!rkmessage->err,
                            "Consumer error at offset %" PRId64 ": %s",
                            exp_offset, rd_kafka_message_errstr(rkmessage));
                TEST_ASSERT(rkmessage->offset == exp_offset,
                            "Expected offset %" PRId64 ", got %" PRId64,
                            exp_offset, rkmessage->offset);
                rd_kafka_message_destroy(rkmessage);
        }

        /* Only the ListOffsets request of the assign() must have been sent. */
        list_offsets_cnt = test_mock_get_matching_request_cnt(
            mcluster, is_list_offsets_request, NULL);
        TEST_ASSERT(list_offsets_cnt == 1,
                    "Expected 1 ListOffsets request, got %" PRIusz,
                    list_offsets_cnt);

        rd_kafka_destroy(c);

        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


int main_0197_seek_during_list_offsets_mock(int argc, char **argv) {
        TEST_SKIP_MOCK_CLUSTER(0);

        do_test_seek_during_list_offsets();

        return 0;
}
