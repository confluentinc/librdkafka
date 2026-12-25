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


/**
 * @brief Create a consumer subscribed to a topic in \p mcluster.
 */
static rd_kafka_t *subscribe(rd_kafka_mock_cluster_t *mcluster,
                             rd_kafka_conf_t *conf) {
        const char *topic = "test";
        rd_kafka_t *c;

        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));

        /* Not test_create_consumer(), which overrides session.timeout.ms */
        test_conf_set(conf, "group.id", "mygroup");
        c = test_create_handle(RD_KAFKA_CONSUMER, conf);
        rd_kafka_poll_set_consumer(c);
        test_consumer_subscribe(c, topic);

        return c;
}

static void poll_for(rd_kafka_t *c, int duration_ms) {
        int64_t end = test_clock() + (int64_t)duration_ms * 1000;

        while (test_clock() < end)
                test_consumer_poll_once(c, NULL, 100);
}

static void wait_assignment(rd_kafka_t *c) {
        rd_kafka_topic_partition_list_t *assignment;
        int64_t end      = test_clock() + 20 * 1000 * 1000;
        int assigned_cnt = 0;

        while (assigned_cnt == 0 && test_clock() < end) {
                test_consumer_poll_once(c, NULL, 100);
                TEST_CALL_ERR__(rd_kafka_assignment(c, &assignment));
                assigned_cnt = assignment->cnt;
                rd_kafka_topic_partition_list_destroy(assignment);
        }

        TEST_ASSERT(assigned_cnt == 1, "Expected 1 assigned partition, got %d",
                    assigned_cnt);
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


/**
 * @brief A large session.timeout.ms must not expire the session at once.
 */
static void do_test_session_timeout(void) {
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_conf_t *conf;
        rd_kafka_t *c;
        size_t join_cnt, heartbeat_cnt;

        SUB_TEST_QUICK();

        mcluster = test_mock_cluster_new(1, &bootstraps);
        conf     = new_conf(bootstraps);
        test_conf_set(conf, "session.timeout.ms", LARGE_MS);
        test_conf_set(conf, "max.poll.interval.ms", "3000000");
        test_conf_set(conf, "heartbeat.interval.ms", "500");
        c = subscribe(mcluster, conf);
        wait_assignment(c);

        rd_kafka_mock_start_request_tracking(mcluster);
        poll_for(c, 3000);

        join_cnt      = request_cnt(mcluster, RD_KAFKAP_JoinGroup);
        heartbeat_cnt = request_cnt(mcluster, RD_KAFKAP_Heartbeat);
        TEST_ASSERT(join_cnt == 0, "Expected no rejoin, got %d JoinGroup",
                    (int)join_cnt);
        TEST_ASSERT(heartbeat_cnt > 0, "Expected heartbeats");

        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief A large heartbeat.interval.ms must not send continuous heartbeats.
 */
static void do_test_heartbeat_interval(void) {
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_conf_t *conf;
        rd_kafka_t *c;
        size_t cnt;

        SUB_TEST_QUICK();

        mcluster = test_mock_cluster_new(1, &bootstraps);
        conf     = new_conf(bootstraps);
        test_conf_set(conf, "heartbeat.interval.ms", LARGE_MS);
        c = subscribe(mcluster, conf);
        wait_assignment(c);

        rd_kafka_mock_start_request_tracking(mcluster);
        poll_for(c, 2000);

        cnt = request_cnt(mcluster, RD_KAFKAP_Heartbeat);
        TEST_ASSERT(cnt <= 1, "Expected at most 1 Heartbeat, got %d", (int)cnt);

        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief A large coordinator.query.interval.ms must not query the
 *        coordinator continuously.
 */
static void do_test_coord_query_interval(void) {
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_conf_t *conf;
        rd_kafka_t *c;
        size_t cnt;

        SUB_TEST_QUICK();

        mcluster = test_mock_cluster_new(1, &bootstraps);
        conf     = new_conf(bootstraps);
        test_conf_set(conf, "coordinator.query.interval.ms", LARGE_MS);
        c = subscribe(mcluster, conf);
        wait_assignment(c);

        rd_kafka_mock_start_request_tracking(mcluster);
        poll_for(c, 2000);

        cnt = request_cnt(mcluster, RD_KAFKAP_FindCoordinator);
        TEST_ASSERT(cnt <= 1, "Expected at most 1 FindCoordinator, got %d",
                    (int)cnt);

        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief A large heartbeat interval provided by the broker must not send
 *        continuous ConsumerGroupHeartbeats.
 */
static void do_test_broker_heartbeat_interval(void) {
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        size_t cnt;

        SUB_TEST_QUICK();

        mcluster = test_mock_cluster_new(1, &bootstraps);
        rd_kafka_mock_set_group_consumer_heartbeat_interval_ms(mcluster,
                                                               LARGE_MS_INT);
        rd_kafka_mock_start_request_tracking(mcluster);
        c = subscribe(mcluster, new_conf(bootstraps));
        poll_for(c, 3000);

        cnt = request_cnt(mcluster, RD_KAFKAP_ConsumerGroupHeartbeat);
        TEST_ASSERT(cnt >= 1 && cnt <= 5,
                    "Expected 1..5 ConsumerGroupHeartbeat, got %d", (int)cnt);

        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief socket.timeout.ms defaults to transaction.timeout.ms - 100 for a
 *        transactional producer, which may exceed the maximum of an explicit
 *        socket.timeout.ms. Requests must not time out early.
 */
static void do_test_txn_socket_timeout(void) {
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_conf_t *conf;
        rd_kafka_t *rk;

        SUB_TEST_QUICK();

        mcluster = test_mock_cluster_new(1, &bootstraps);
        conf     = new_conf(bootstraps);
        test_conf_set(conf, "transactional.id", "mytxn");
        test_conf_set(conf, "transaction.timeout.ms", "2147584");
        /* Keep requests in flight across the request timeout scans. */
        rd_kafka_mock_broker_set_rtt(mcluster, 1, 1500);
        rk = test_create_handle(RD_KAFKA_PRODUCER, conf);

        TEST_CALL_ERROR__(rd_kafka_init_transactions(rk, 30 * 1000));

        rd_kafka_destroy(rk);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief An unknown topic must not be failed within
 *        topic.metadata.propagation.max.ms.
 */
static void do_test_propagation_max(void) {
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_conf_t *conf;
        rd_kafka_t *rk;
        int64_t end;

        SUB_TEST_QUICK();

        mcluster = test_mock_cluster_new(1, &bootstraps);
        conf     = new_conf(bootstraps);
        test_conf_set(conf, "topic.metadata.propagation.max.ms", LARGE_MS);
        test_conf_set(conf, "allow.auto.create.topics", "false");
        rk = test_create_handle(RD_KAFKA_PRODUCER, conf);

        TEST_CALL_ERR__(rd_kafka_producev(rk, RD_KAFKA_V_TOPIC("nonexistent"),
                                          RD_KAFKA_V_VALUE("v", 1),
                                          RD_KAFKA_V_END));

        end = test_clock() + 3 * 1000 * 1000;
        while (test_clock() < end)
                rd_kafka_poll(rk, 100);

        TEST_ASSERT(rd_kafka_outq_len(rk) == 1,
                    "Expected the message to still be queued, outq_len %d",
                    rd_kafka_outq_len(rk));

        rd_kafka_purge(rk, RD_KAFKA_PURGE_F_QUEUE);
        rd_kafka_destroy(rk);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief A large push interval provided by the broker must not request the
 *        telemetry subscriptions continuously.
 *
 * @param push_interval_ms Push interval returned by the broker.
 * @param with_metrics Whether the broker asks for metrics, which makes the
 *                     client apply a jitter to the interval.
 */
static void do_test_telemetry_push_interval(int64_t push_interval_ms,
                                            rd_bool_t with_metrics) {
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *rk;
        char *metrics[] = {(char *)""};
        size_t cnt;

        SUB_TEST_QUICK("%" PRId64 "ms, %s metrics", push_interval_ms,
                       with_metrics ? "with" : "without");

        mcluster = test_mock_cluster_new(1, &bootstraps);
        if (with_metrics)
                rd_kafka_mock_telemetry_set_requested_metrics(mcluster, metrics,
                                                              1);
        rd_kafka_mock_telemetry_set_push_interval(mcluster, push_interval_ms);
        rd_kafka_mock_start_request_tracking(mcluster);
        rk = test_create_handle(RD_KAFKA_PRODUCER, new_conf(bootstraps));
        rd_sleep(3);

        cnt = request_cnt(mcluster, RD_KAFKAP_GetTelemetrySubscriptions);
        TEST_ASSERT(cnt >= 1 && cnt <= 2,
                    "Expected 1..2 GetTelemetrySubscriptions, got %d",
                    (int)cnt);

        rd_kafka_destroy(rk);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The largest transaction.timeout.ms is valid with any smaller
 *        socket.timeout.ms, while a socket.timeout.ms more than 100 ms above
 *        transaction.timeout.ms is still rejected.
 */
static void do_test_txn_timeout_conf(void) {
        static const struct {
                const char *transaction_timeout_ms;
                const char *socket_timeout_ms;
                rd_bool_t valid;
        } cases[] = {{"2147483647", "1000", rd_true},
                     {"2147483600", "1000", rd_true},
                     {"10000", "10100", rd_true},
                     {"10000", "10101", rd_false}};
        size_t i;

        SUB_TEST_QUICK();

        for (i = 0; i < RD_ARRAYSIZE(cases); i++) {
                rd_kafka_conf_t *conf;
                rd_kafka_t *rk;
                char errstr[512];

                test_conf_init(&conf, NULL, 30);
                test_conf_set(conf, "transactional.id", "mytxn");
                test_conf_set(conf, "transaction.timeout.ms",
                              cases[i].transaction_timeout_ms);
                test_conf_set(conf, "socket.timeout.ms",
                              cases[i].socket_timeout_ms);

                rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr,
                                  sizeof(errstr));
                TEST_ASSERT(!rk == !cases[i].valid,
                            "transaction.timeout.ms=%s socket.timeout.ms=%s: "
                            "expected %s, got %s",
                            cases[i].transaction_timeout_ms,
                            cases[i].socket_timeout_ms,
                            cases[i].valid ? "success" : "failure",
                            rk ? "success" : errstr);
                if (rk)
                        rd_kafka_destroy(rk);
                else
                        rd_kafka_conf_destroy(conf);
        }

        SUB_TEST_PASS();
}


int main_0199_int_overflow_mock(int argc, char **argv) {
        TEST_SKIP_MOCK_CLUSTER(0);

        do_test_coord_cache_max_age();

        if (test_consumer_group_protocol_classic())
                do_test_session_timeout();

        if (test_consumer_group_protocol_classic())
                do_test_heartbeat_interval();

        do_test_coord_query_interval();

        if (!test_consumer_group_protocol_classic())
                do_test_broker_heartbeat_interval();

        do_test_txn_socket_timeout();

        do_test_propagation_max();

        do_test_telemetry_push_interval(LARGE_MS_INT, rd_false);
        /* Larger, to overflow with the smallest jitter too */
        do_test_telemetry_push_interval(5000000, rd_true);

        do_test_txn_timeout_conf();

        return 0;
}
