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
 * @name Metadata responses with no brokers.
 *
 * A broker can send Metadata responses with no brokers.
 * Example: a ZooKeeper broker after a restart, before it gets
 * UpdateMetadata from the controller.
 * The client must ignore these responses and try again.
 * It must not remove the brokers it knows, and it must not
 * report the subscribed topic as not available.
 */


static rd_bool_t is_metadata_request(rd_kafka_mock_request_t *request,
                                     void *opaque) {
        return rd_kafka_mock_request_api_key(request) == RD_KAFKAP_Metadata;
}


/**
 * @brief Poll the consumer for \p duration_ms.
 *
 * @returns the number of consumer errors.
 */
static int poll_count_errors(rd_kafka_t *rk, int duration_ms) {
        int err_cnt = 0;
        test_timing_t t;
        rd_ts_t end = test_clock() + (rd_ts_t)duration_ms * 1000;

        TIMING_START(&t, "POLL");
        while (test_clock() < end) {
                rd_kafka_message_t *rkm = rd_kafka_consumer_poll(rk, 100);
                if (!rkm)
                        continue;
                if (rkm->err && rkm->err != RD_KAFKA_RESP_ERR__PARTITION_EOF) {
                        TEST_SAY("Consumer error: %s\n",
                                 rd_kafka_message_errstr(rkm));
                        err_cnt++;
                }
                rd_kafka_message_destroy(rkm);
        }
        TIMING_STOP(&t);

        return err_cnt;
}


/**
 * @brief All brokers send Metadata responses with no brokers for a time.
 *        The consumer must not get errors, and it must consume new
 *        messages when the brokers send full Metadata responses again.
 */
static void do_test_metadata_no_brokers(void) {
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_conf_t *conf;
        rd_kafka_t *c;
        const char *topic = test_mk_topic_name(__FUNCTION__, 0);
        uint64_t testid   = test_id_generate();
        const int msgcnt  = 10;
        size_t metadata_cnt;
        int err_cnt;

        SUB_TEST_QUICK();

        mcluster = test_mock_cluster_new(3, &bootstraps);
        rd_kafka_mock_topic_create(mcluster, topic, 4, 3);

        test_produce_msgs_easy_v(topic, testid, RD_KAFKA_PARTITION_UA, 0,
                                 msgcnt, 10, "bootstrap.servers", bootstraps,
                                 NULL);

        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "auto.offset.reset", "earliest");
        test_conf_set(conf, "topic.metadata.refresh.interval.ms", "500");
        c = test_create_consumer(topic, NULL, conf, NULL);
        test_consumer_subscribe(c, topic);

        TEST_SAY("Consume the first messages\n");
        test_consumer_poll("first", c, testid, -1, 0, msgcnt, NULL);

        TEST_SAY("All brokers send Metadata with no brokers\n");
        rd_kafka_mock_start_request_tracking(mcluster);
        rd_kafka_mock_broker_set_metadata_empty(mcluster, -1, rd_true);

        err_cnt = poll_count_errors(c, 3000);

        metadata_cnt = test_mock_get_matching_request_cnt(
            mcluster, is_metadata_request, NULL);
        rd_kafka_mock_stop_request_tracking(mcluster);
        TEST_ASSERT(metadata_cnt >= 2,
                    "Expected at least 2 Metadata requests, not %" PRIusz,
                    metadata_cnt);
        TEST_ASSERT(err_cnt == 0, "Expected no consumer errors, not %d",
                    err_cnt);

        TEST_SAY("All brokers send full Metadata again\n");
        rd_kafka_mock_broker_set_metadata_empty(mcluster, -1, rd_false);

        test_produce_msgs_easy_v(topic, testid, RD_KAFKA_PARTITION_UA, msgcnt,
                                 msgcnt, 10, "bootstrap.servers", bootstraps,
                                 NULL);
        test_consumer_poll("second", c, testid, -1, msgcnt, msgcnt, NULL);

        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


int main_0197_metadata_no_brokers_mock(int argc, char **argv) {
        TEST_SKIP_MOCK_CLUSTER(0);

        do_test_metadata_no_brokers();

        return 0;
}
