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


/**
 * @name The metadata cache max age must not overflow when converted to
 *       microseconds.
 *
 * A group.protocol=consumer assignment carries topic ids which are resolved
 * to names through the metadata cache. The expiry time was computed with a
 * 32-bit multiplication: for a max age of 2147484 to 4294967 ms it wrapped to
 * a negative value, so every entry had expired when it was inserted and the
 * consumer never took any partition.
 */


/**
 * @brief Subscribe with \p property set to \p value, which results in a
 *        metadata.max.age.ms of 2147484, and expect an assignment.
 */
static void do_test_assignment_with_large_max_age(const char *property,
                                                  const char *value) {
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_conf_t *conf;
        rd_kafka_t *c;
        rd_kafka_topic_partition_list_t *assignment;
        const char *topic = "test";
        int64_t tmout;
        int assigned_cnt = 0;

        SUB_TEST_QUICK("%s=%s", property, value);

        mcluster = test_mock_cluster_new(1, &bootstraps);
        rd_kafka_mock_set_group_consumer_heartbeat_interval_ms(mcluster, 500);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));

        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "security.protocol", "PLAINTEXT");
        test_conf_set(conf, property, value);

        c = test_create_consumer("mygroup", NULL, conf, NULL);
        test_consumer_subscribe(c, topic);

        tmout = test_clock() + 20 * 1000 * 1000;
        while (assigned_cnt == 0 && test_clock() < tmout) {
                test_consumer_poll_once(c, NULL, 100);
                TEST_CALL_ERR__(rd_kafka_assignment(c, &assignment));
                assigned_cnt = assignment->cnt;
                rd_kafka_topic_partition_list_destroy(assignment);
        }

        TEST_ASSERT(assigned_cnt == 1, "Expected 1 assigned partition, got %d",
                    assigned_cnt);

        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


int main_0198_metadata_max_age_mock(int argc, char **argv) {
        TEST_SKIP_MOCK_CLUSTER(0);

        if (test_consumer_group_protocol_classic()) {
                TEST_SKIP("Test only for group.protocol=consumer\n");
                return 0;
        }

        do_test_assignment_with_large_max_age("metadata.max.age.ms", "2147484");

        /* Unset metadata.max.age.ms defaults to three times this value */
        do_test_assignment_with_large_max_age(
            "topic.metadata.refresh.interval.ms", "715828");

        return 0;
}
