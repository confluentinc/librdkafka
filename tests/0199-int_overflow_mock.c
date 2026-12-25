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

#include "rdkafka_protocol.h"


/**
 * @name Millisecond intervals must not overflow when converted to
 *       microseconds.
 *
 * Above 2147483 ms the value in microseconds doesn't fit in a 32-bit int.
 * The wrapped value is typically negative, so timers fire continuously and
 * deadlines have already passed when they're set.
 */

/** Smallest millisecond value whose microseconds don't fit in an int */
#define LARGE_MS_INT 2147484
#define LARGE_MS     "2147484"


static rd_bool_t match_api_key(rd_kafka_mock_request_t *request, void *opaque) {
        return rd_kafka_mock_request_api_key(request) == *(int16_t *)opaque;
}

/**
 * @returns the number of \p ApiKey requests received by \p mcluster.
 */
static size_t request_cnt(rd_kafka_mock_cluster_t *mcluster, int16_t ApiKey) {
        return test_mock_get_matching_request_cnt(mcluster, match_api_key,
                                                  &ApiKey);
}


static rd_kafka_conf_t *new_conf(const char *bootstraps) {
        rd_kafka_conf_t *conf;

        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "security.protocol", "PLAINTEXT");

        return conf;
}


static void list_group_offsets(rd_kafka_t *rk) {
        rd_kafka_queue_t *q = rd_kafka_queue_new(rk);
        rd_kafka_topic_partition_list_t *partitions;
        rd_kafka_ListConsumerGroupOffsets_t *request;
        rd_kafka_event_t *rkev;

        partitions = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(partitions, "test", 0);
        request = rd_kafka_ListConsumerGroupOffsets_new("mygroup", partitions);
        rd_kafka_ListConsumerGroupOffsets(rk, &request, 1, NULL, q);

        rkev = test_wait_admin_result(
            q, RD_KAFKA_EVENT_LISTCONSUMERGROUPOFFSETS_RESULT, 10 * 1000);
        TEST_CALL_ERR__(rd_kafka_event_error(rkev));

        rd_kafka_event_destroy(rkev);
        rd_kafka_ListConsumerGroupOffsets_destroy(request);
        rd_kafka_topic_partition_list_destroy(partitions);
        rd_kafka_queue_destroy(q);
}

/**
 * @brief The coordinator cache expires after metadata.max.age.ms: a second
 *        coordinator request must use the cached coordinator.
 */
static void do_test_coord_cache_max_age(void) {
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_conf_t *conf;
        rd_kafka_t *rk;
        size_t cnt;

        SUB_TEST_QUICK();

        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, "test", 1, 1));
        conf = new_conf(bootstraps);
        test_conf_set(conf, "metadata.max.age.ms", LARGE_MS);
        rk = test_create_handle(RD_KAFKA_PRODUCER, conf);

        rd_kafka_mock_start_request_tracking(mcluster);
        list_group_offsets(rk);
        /* The cache is expired once a second. */
        rd_sleep(2);
        list_group_offsets(rk);

        cnt = request_cnt(mcluster, RD_KAFKAP_FindCoordinator);
        TEST_ASSERT(cnt == 1, "Expected 1 FindCoordinator, got %d", (int)cnt);

        rd_kafka_destroy(rk);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


int main_0199_int_overflow_mock(int argc, char **argv) {
        TEST_SKIP_MOCK_CLUSTER(0);

        do_test_coord_cache_max_age();

        return 0;
}
