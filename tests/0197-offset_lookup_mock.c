/*
 * librdkafka - Apache Kafka C library
 *
 * Copyright (c) 2026, Mishmish Dev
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


int main_0197_offset_lookup_mock(int argc, char **argv) {
        const char *topic    = test_mk_topic_name("0197_offset_lookup", 1);
        const int timeout_ms = tmout_multip(5000);
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_conf_t *conf;
        rd_kafka_t *rk;
        rd_kafka_topic_partition_list_t *offsets;
        rd_kafka_topic_partition_t *partition;
        int64_t low, high;

        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));
        test_conf_init(&conf, NULL, 10);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "enable.partition.eof", "true");
        rk = test_create_consumer(topic, NULL, conf, NULL);

        TEST_CALL_ERR__(rd_kafka_query_watermark_offsets(rk, topic, 0, &low,
                                                         &high, timeout_ms));
        TEST_ASSERT(low == 0 && high == 0,
                    "Expected empty watermarks, got %" PRId64 " and %" PRId64,
                    low, high);

        offsets   = rd_kafka_topic_partition_list_new(1);
        partition = rd_kafka_topic_partition_list_add(offsets, topic, 0);
        partition->offset = 1;
        TEST_CALL_ERR__(rd_kafka_offsets_for_times(rk, offsets, timeout_ms));
        TEST_CALL_ERR__(partition->err);

        partition->offset = 0;
        TEST_CALL_ERR__(rd_kafka_assign(rk, offsets));
        rd_kafka_topic_partition_list_destroy(offsets);
        test_consumer_poll_expect_err(rk, 0, timeout_ms,
                                      RD_KAFKA_RESP_ERR__PARTITION_EOF);

        TEST_CALL_ERR__(rd_kafka_consumer_close(rk));
        rd_kafka_destroy(rk);
        test_mock_cluster_destroy(mcluster);
        return 0;
}
