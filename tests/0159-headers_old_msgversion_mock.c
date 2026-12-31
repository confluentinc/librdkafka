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
 * @name Messages with headers must not be sent without them to brokers
 *       which only support MsgVersion 0 or 1.
 */

#define _MSG_CNT 4

static void
dr_msg_cb(rd_kafka_t *rk, const rd_kafka_message_t *rkmessage, void *opaque) {
        rd_kafka_resp_err_t *err = rkmessage->_private;
        *err                     = rkmessage->err;
}

/**
 * @param max_version Highest ProduceRequest and FetchRequest version of the
 *                    broker, 2 gives MsgVersion 1 and 1 gives MsgVersion 0.
 */
static void do_test_headers(int16_t max_version) {
        const char *topic = test_mk_topic_name(__FUNCTION__, 1);
        /* Messages with headers first and between headerless ones */
        const rd_bool_t with_headers[_MSG_CNT] = {rd_true, rd_false, rd_true,
                                                  rd_false};
        rd_kafka_resp_err_t errs[_MSG_CNT];
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        rd_kafka_conf_t *conf;
        rd_kafka_t *rk;
        int64_t lo = -1, hi = -1;
        int i;

        SUB_TEST_QUICK("max version %d", max_version);

        mcluster = test_mock_cluster_new(1, &bootstraps);
        rd_kafka_mock_topic_create(mcluster, topic, 1, 1);
        rd_kafka_mock_set_apiversion(mcluster, RD_KAFKAP_Produce, 0,
                                     max_version);
        rd_kafka_mock_set_apiversion(mcluster, RD_KAFKAP_Fetch, 0, max_version);

        test_conf_init(&conf, NULL, 30);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "linger.ms", "100");
        rd_kafka_conf_set_dr_msg_cb(conf, dr_msg_cb);
        rk = test_create_handle(RD_KAFKA_PRODUCER, conf);

        for (i = 0; i < _MSG_CNT; i++) {
                errs[i] = RD_KAFKA_RESP_ERR__IN_PROGRESS;
                if (with_headers[i])
                        TEST_CALL_ERR__(rd_kafka_producev(
                            rk, RD_KAFKA_V_TOPIC(topic),
                            RD_KAFKA_V_PARTITION(0),
                            RD_KAFKA_V_VALUE("value", 5),
                            RD_KAFKA_V_HEADER("h", "v", 1),
                            RD_KAFKA_V_OPAQUE(&errs[i]), RD_KAFKA_V_END));
                else
                        TEST_CALL_ERR__(rd_kafka_producev(
                            rk, RD_KAFKA_V_TOPIC(topic),
                            RD_KAFKA_V_PARTITION(0),
                            RD_KAFKA_V_VALUE("value", 5),
                            RD_KAFKA_V_OPAQUE(&errs[i]), RD_KAFKA_V_END));
        }

        TEST_CALL_ERR__(rd_kafka_flush(rk, 10000));

        for (i = 0; i < _MSG_CNT; i++) {
                rd_kafka_resp_err_t exp =
                    with_headers[i] ? RD_KAFKA_RESP_ERR__UNSUPPORTED_FEATURE
                                    : RD_KAFKA_RESP_ERR_NO_ERROR;
                TEST_ASSERT(errs[i] == exp, "message %d: expected %s, not %s",
                            i, rd_kafka_err2name(exp),
                            rd_kafka_err2name(errs[i]));
        }

        TEST_CALL_ERR__(
            rd_kafka_query_watermark_offsets(rk, topic, 0, &lo, &hi, 10000));
        TEST_ASSERT(hi - lo == 2, "expected 2 messages in the log, not %d",
                    (int)(hi - lo));

        rd_kafka_destroy(rk);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}

int main_0159_headers_old_msgversion_mock(int argc, char **argv) {
        TEST_SKIP_MOCK_CLUSTER(0);

        do_test_headers(2);
        do_test_headers(1);

        return 0;
}
