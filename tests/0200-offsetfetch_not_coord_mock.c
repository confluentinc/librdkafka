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

#include <stdarg.h>

#ifndef _WIN32
#include <netdb.h>
#else
#define WIN32_MEAN_AND_LEAN
#include <winsock2.h>
#include <ws2ipdef.h>
#include <ws2tcpip.h>
#endif

/**
 * @name Request-level coordinator errors on OffsetFetch (#5586).
 *
 * A consumer that assign()s a partition without an offset fetches the
 * group's committed offset before it starts fetching. Since OffsetFetch v2 a
 * broker that is no longer (or not yet) the group coordinator replies with a
 * top-level NOT_COORDINATOR or COORDINATOR_NOT_AVAILABLE and an empty topics
 * array, and a new coordinator replies the same way with
 * COORDINATOR_LOAD_IN_PROGRESS while it loads the group's offsets. The
 * partition stayed on the assignment's queried list forever, and a non-empty
 * queried list blocks every later offset query, so the partition was never
 * consumed. A request that got no reply while the assignment changed left the
 * partition there too.
 */

#define MSGCNT           10
#define COMMITTED_OFFSET 4


/**
 * @brief Commit \p offset for every partition of \p topic in \p group.
 */
static void commit_offsets(const char *bootstraps,
                           const char *group,
                           const char *topic,
                           int partition_cnt,
                           int64_t offset) {
        rd_kafka_conf_t *conf;
        rd_kafka_t *c;
        rd_kafka_topic_partition_list_t *offsets;
        int i;

        test_conf_init(&conf, NULL, 30);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "enable.auto.commit", "false");
        c = test_create_consumer(group, NULL, conf, NULL);

        offsets = rd_kafka_topic_partition_list_new(partition_cnt);
        for (i = 0; i < partition_cnt; i++)
                rd_kafka_topic_partition_list_add(offsets, topic, i)->offset =
                    offset;
        TEST_CALL_ERR__(rd_kafka_commit(c, offsets, 0 /*sync*/));
        rd_kafka_topic_partition_list_destroy(offsets);

        test_consumer_close(c);
        rd_kafka_destroy(c);
}


/**
 * @brief Create a consumer in \p group, with \p socket_timeout_ms as
 *        socket.timeout.ms unless it's NULL.
 */
static rd_kafka_t *create_consumer(const char *bootstraps,
                                   const char *group,
                                   const char *socket_timeout_ms) {
        rd_kafka_conf_t *conf;

        test_conf_init(&conf, NULL, 30);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "enable.auto.commit", "false");
        /* Fail instead of resetting if the committed offset isn't used. */
        test_conf_set(conf, "auto.offset.reset", "error");
        /* The backoff check in do_test_coord_err_retried() relies on it. */
        test_conf_set(conf, "retry.backoff.ms", "100");
        if (socket_timeout_ms)
                test_conf_set(conf, "socket.timeout.ms", socket_timeout_ms);
        return test_create_consumer(group, NULL, conf, NULL);
}


/**
 * @brief Consume the records after the committed offset from each of the
 *        \p partition_cnt partitions, checking that each partition starts at
 *        the committed offset and that no error reaches the application.
 */
static void consume_from_committed(rd_kafka_t *c, int partition_cnt) {
        int64_t next_offset[2];
        const int timeout_ms = tmout_multip(10000);
        int exp_cnt          = partition_cnt * (MSGCNT - COMMITTED_OFFSET);
        int cnt              = 0;
        int i;
        test_timing_t t_consume;

        TEST_ASSERT(partition_cnt <= (int)RD_ARRAYSIZE(next_offset));
        for (i = 0; i < partition_cnt; i++)
                next_offset[i] = COMMITTED_OFFSET;

        TIMING_START(&t_consume, "CONSUME");
        while (cnt < exp_cnt) {
                rd_kafka_message_t *rkm;

                TEST_ASSERT(TIMING_DURATION(&t_consume) <
                                (int64_t)timeout_ms * 1000,
                            "Consumed %d/%d records in %dms: a partition is "
                            "still waiting for its committed offset",
                            cnt, exp_cnt, timeout_ms);

                rkm = rd_kafka_consumer_poll(c, 100);
                if (!rkm)
                        continue;

                TEST_ASSERT(!rkm->err, "Unexpected consumer error: %s",
                            rd_kafka_message_errstr(rkm));
                TEST_ASSERT(rkm->partition >= 0 &&
                                rkm->partition < partition_cnt,
                            "Unexpected partition %" PRId32, rkm->partition);
                TEST_ASSERT(rkm->offset == next_offset[rkm->partition],
                            "Partition %" PRId32 ": expected offset %" PRId64
                            ", got %" PRId64,
                            rkm->partition, next_offset[rkm->partition],
                            rkm->offset);

                next_offset[rkm->partition]++;
                cnt++;
                rd_kafka_message_destroy(rkm);
        }
        TIMING_STOP(&t_consume);
}


/**
 * @returns the number of tracked \p api_key requests, storing up to \p size
 *          of their timestamps (in microseconds) in \p ts and of the ids of
 *          the brokers they were sent to in \p broker_ids, each unless NULL.
 */
static size_t get_requests(rd_kafka_mock_cluster_t *mcluster,
                           int16_t api_key,
                           int64_t *ts,
                           int32_t *broker_ids,
                           size_t size) {
        rd_kafka_mock_request_t **requests;
        size_t request_cnt, i, cnt = 0;

        requests = rd_kafka_mock_get_requests(mcluster, &request_cnt);
        for (i = 0; i < request_cnt; i++) {
                if (rd_kafka_mock_request_api_key(requests[i]) != api_key)
                        continue;
                if (ts && cnt < size)
                        ts[cnt] = rd_kafka_mock_request_timestamp(requests[i]);
                if (broker_ids && cnt < size)
                        broker_ids[cnt] = rd_kafka_mock_request_id(requests[i]);
                cnt++;
        }
        rd_kafka_mock_request_destroy_array(requests, request_cnt);

        return cnt;
}


/**
 * @brief Wait for \p cnt \p api_key requests to reach the cluster.
 */
static void
wait_requests(rd_kafka_mock_cluster_t *mcluster, int16_t api_key, size_t cnt) {
        const int timeout_ms = tmout_multip(5000);
        test_timing_t t_wait;

        TIMING_START(&t_wait, "WAIT_REQUESTS");
        while (get_requests(mcluster, api_key, NULL, NULL, 0) < cnt) {
                TEST_ASSERT(TIMING_DURATION(&t_wait) <
                                (int64_t)timeout_ms * 1000,
                            "Fewer than %" PRIusz " %s request(s) sent in %dms",
                            cnt, rd_kafka_ApiKey2str(api_key), timeout_ms);
                rd_usleep(10 * 1000, 0);
        }
        TIMING_STOP(&t_wait);
}


/**
 * @brief Incrementally assign partition \p partition of \p topic, starting
 *        from its committed offset, or unassign it if \p unassign is true.
 */
static void incremental_assign(rd_kafka_t *c,
                               const char *topic,
                               int32_t partition,
                               rd_bool_t unassign) {
        rd_kafka_topic_partition_list_t *parts =
            rd_kafka_topic_partition_list_new(1);

        rd_kafka_topic_partition_list_add(parts, topic, partition)->offset =
            RD_KAFKA_OFFSET_STORED;
        if (unassign)
                test_consumer_incremental_unassign("unassign", c, parts);
        else
                test_consumer_incremental_assign("assign", c, parts);
        rd_kafka_topic_partition_list_destroy(parts);
}


/**
 * @brief Check that the first tracked OffsetFetch request went to broker 1
 *        and the last one to broker 2.
 */
static void check_offsetfetch_moved(rd_kafka_mock_cluster_t *mcluster) {
        int32_t broker_ids[16];
        size_t cnt, i;

        cnt = get_requests(mcluster, RD_KAFKAP_OffsetFetch, NULL, broker_ids,
                           RD_ARRAYSIZE(broker_ids));
        TEST_ASSERT(cnt >= 2 && cnt <= RD_ARRAYSIZE(broker_ids),
                    "Expected 2 to %" PRIusz
                    " OffsetFetch requests, got %" PRIusz,
                    RD_ARRAYSIZE(broker_ids), cnt);
        for (i = 0; i < cnt; i++)
                TEST_SAY("OffsetFetch #%" PRIusz " sent to broker %" PRId32
                         "\n",
                         i, broker_ids[i]);
        TEST_ASSERT(broker_ids[0] == 1 && broker_ids[cnt - 1] == 2,
                    "Expected the first OffsetFetch request on broker 1 and "
                    "the last one on broker 2, got %" PRId32 " and %" PRId32,
                    broker_ids[0], broker_ids[cnt - 1]);
}


/**
 * @brief Wait until consumer \p c, that just started, uses its coordinator and
 *        is done with its startup coordinator queries.
 *
 * The first query finds the coordinator and setting it triggers a second one,
 * which isn't sent if no broker is up at that time. More queries are sent, one
 * per second, until the coordinator's connection is up. Fetching the committed
 * offset of \p topic waits for that. The next query is then only sent after
 * coordinator.query.interval.ms, so only an error makes the consumer look for
 * a new coordinator.
 *
 * Clears the tracked requests.
 */
static void wait_startup_coord_queries(rd_kafka_mock_cluster_t *mcluster,
                                       rd_kafka_t *c,
                                       const char *topic) {
        rd_kafka_topic_partition_list_t *parts =
            rd_kafka_topic_partition_list_new(1);
        int i;

        rd_kafka_topic_partition_list_add(parts, topic, 0);
        TEST_CALL_ERR__(rd_kafka_committed(c, parts, tmout_multip(10000)));
        rd_kafka_topic_partition_list_destroy(parts);

        /* A second query that was sent is about to reach the cluster. */
        for (i = 0; i < tmout_multip(500) / 10 &&
                    get_requests(mcluster, RD_KAFKAP_FindCoordinator, NULL,
                                 NULL, 0) < 2;
             i++)
                rd_usleep(10 * 1000, 0);
        rd_kafka_mock_clear_requests(mcluster);
}


/**
 * @brief The first \p err_cnt OffsetFetch requests fail with a request-level
 *        \p err: the consumer must retry with a backoff, without raising the
 *        error, and start from the committed offset.
 */
static void do_test_coord_err_retried(rd_kafka_resp_err_t err, int err_cnt) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        int64_t ts[16];
        size_t req_cnt, i;
        int j;

        SUB_TEST_QUICK("%s x %d", rd_kafka_err2name(err), err_cnt);

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = test_mock_cluster_new(1, &bootstraps);
        rd_kafka_mock_topic_create(mcluster, topic, 1, 1);
        test_produce_msgs_easy_v(topic, 0, 0, 0, MSGCNT, 16,
                                 "bootstrap.servers", bootstraps, NULL);
        commit_offsets(bootstraps, topic, topic, 1, COMMITTED_OFFSET);

        for (j = 0; j < err_cnt; j++)
                rd_kafka_mock_push_request_errors(
                    mcluster, RD_KAFKAP_OffsetFetch, 1, err);

        rd_kafka_mock_start_request_tracking(mcluster);

        c = create_consumer(bootstraps, topic, NULL);
        test_consumer_assign_partition("assign", c, topic, 0,
                                       RD_KAFKA_OFFSET_STORED);

        consume_from_committed(c, 1);

        req_cnt = get_requests(mcluster, RD_KAFKAP_OffsetFetch, ts, NULL,
                               RD_ARRAYSIZE(ts));
        TEST_ASSERT(req_cnt == (size_t)err_cnt + 1,
                    "Expected %d OffsetFetch requests, got %" PRIusz,
                    err_cnt + 1, req_cnt);

        /* retry.backoff.ms is 100 with up to 20% jitter: a request sent at
         * once means the error was not retried but the partition was
         * queried again without a backoff. */
        for (i = 1; i < req_cnt; i++) {
                int64_t gap_ms = (ts[i] - ts[i - 1]) / 1000;
                TEST_SAY("OffsetFetch #%" PRIusz " sent %" PRId64
                         "ms after the previous one\n",
                         i, gap_ms);
                TEST_ASSERT(gap_ms >= 50,
                            "OffsetFetch #%" PRIusz " was sent %" PRId64
                            "ms after the previous one, expected a backoff",
                            i, gap_ms);
        }

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The first OffsetFetch request fails with \p err after the assignment
 *        changed, so the OffsetFetch handler can't retry the request: the
 *        queried partition must go back to the pending list and be queried
 *        again, together with the partition added meanwhile.
 *
 * @param err is a request-level error, or RD_KAFKA_RESP_ERR__TIMED_OUT for a
 *            request whose reply comes after it timed out.
 */
static void do_test_assignment_changed(rd_kafka_resp_err_t err) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        rd_bool_t timed_out = err == RD_KAFKA_RESP_ERR__TIMED_OUT;

        SUB_TEST_QUICK("%s", rd_kafka_err2name(err));

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = test_mock_cluster_new(1, &bootstraps);
        rd_kafka_mock_topic_create(mcluster, topic, 2, 1);
        test_produce_msgs_easy_v(topic, 0, 0, 0, MSGCNT, 16,
                                 "bootstrap.servers", bootstraps, NULL);
        test_produce_msgs_easy_v(topic, 0, 1, 0, MSGCNT, 16,
                                 "bootstrap.servers", bootstraps, NULL);
        commit_offsets(bootstraps, topic, topic, 2, COMMITTED_OFFSET);

        if (timed_out)
                /* Reply after socket.timeout.ms (1500 below), so the request
                 * times out after the assignment changed. */
                rd_kafka_mock_broker_push_request_error_rtts(
                    mcluster, 1, RD_KAFKAP_OffsetFetch, 1,
                    RD_KAFKA_RESP_ERR_NO_ERROR, 4000);
        else
                /* Delay the failed reply so the assignment can change
                 * meanwhile. */
                rd_kafka_mock_broker_push_request_error_rtts(
                    mcluster, 1, RD_KAFKAP_OffsetFetch, 1, err,
                    tmout_multip(2000));

        rd_kafka_mock_start_request_tracking(mcluster);

        /* 1500 is the lowest socket.timeout.ms that doesn't warn with the
         * default fetch.wait.max.ms. */
        c = create_consumer(bootstraps, topic, timed_out ? "1500" : NULL);

        incremental_assign(c, topic, 0, rd_false);
        wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 1);

        /* Changes the assignment version while the request is in flight. */
        incremental_assign(c, topic, 1, rd_false);

        consume_from_committed(c, 2);

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief While the OffsetFetch request of partition 1 is in flight, the
 *        partition is unassigned and partition 0 assigned, which sends a
 *        second request. When the first one then fails with a request-level
 *        error, partition 0 must not be queried again: the second request,
 *        still in flight, queries it.
 */
static void do_test_assignment_replaced(void) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        size_t req_cnt;

        SUB_TEST_QUICK();

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = test_mock_cluster_new(1, &bootstraps);
        rd_kafka_mock_topic_create(mcluster, topic, 2, 1);
        test_produce_msgs_easy_v(topic, 0, 0, 0, MSGCNT, 16,
                                 "bootstrap.servers", bootstraps, NULL);
        test_produce_msgs_easy_v(topic, 0, 1, 0, MSGCNT, 16,
                                 "bootstrap.servers", bootstraps, NULL);
        commit_offsets(bootstraps, topic, topic, 2, COMMITTED_OFFSET);

        /* The first request fails while the second one is in flight. */
        rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 1, RD_KAFKAP_OffsetFetch, 2,
            RD_KAFKA_RESP_ERR_NOT_COORDINATOR, tmout_multip(2000),
            RD_KAFKA_RESP_ERR_NO_ERROR, tmout_multip(3000));

        rd_kafka_mock_start_request_tracking(mcluster);

        c = create_consumer(bootstraps, topic, NULL);

        incremental_assign(c, topic, 1, rd_false);
        wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 1);
        incremental_assign(c, topic, 1, rd_true);
        incremental_assign(c, topic, 0, rd_false);
        wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 2);

        consume_from_committed(c, 1);

        req_cnt = get_requests(mcluster, RD_KAFKAP_OffsetFetch, NULL, NULL, 0);
        TEST_ASSERT(req_cnt == 2,
                    "Expected 2 OffsetFetch requests, got %" PRIusz, req_cnt);

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The group coordinator moves from broker 1 to broker 2 before the
 *        first OffsetFetch request: broker 1 replies NOT_COORDINATOR, so the
 *        consumer must query the coordinator again and retry the request on
 *        broker 2.
 */
static void do_test_coord_moves(void) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;

        SUB_TEST_QUICK();

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = test_mock_cluster_new(2, &bootstraps);
        rd_kafka_mock_topic_create(mcluster, topic, 1, 1);
        rd_kafka_mock_coordinator_set(mcluster, "group", topic, 1);
        test_produce_msgs_easy_v(topic, 0, 0, 0, MSGCNT, 16,
                                 "bootstrap.servers", bootstraps, NULL);
        commit_offsets(bootstraps, topic, topic, 1, COMMITTED_OFFSET);

        rd_kafka_mock_start_request_tracking(mcluster);

        c = create_consumer(bootstraps, topic, NULL);
        wait_startup_coord_queries(mcluster, c, topic);

        rd_kafka_mock_coordinator_set(mcluster, "group", topic, 2);

        test_consumer_assign_partition("assign", c, topic, 0,
                                       RD_KAFKA_OFFSET_STORED);

        consume_from_committed(c, 1);
        check_offsetfetch_moved(mcluster);

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The group coordinator moves to a broker that only supports older
 *        OffsetFetch versions while the first request is in flight. Its
 *        retry, built for the previous coordinator, can't be sent, so the
 *        partition must be queried again with a new request.
 */
static void do_test_coord_moves_older_version(void) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;

        SUB_TEST_QUICK();

        /* The old coordinator closes the connection if a retry reaches it
         * after the version change. */
        test_curr->is_fatal_cb = test_error_is_not_fatal_cb;

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = test_mock_cluster_new(2, &bootstraps);
        rd_kafka_mock_topic_create(mcluster, topic, 1, 1);
        rd_kafka_mock_coordinator_set(mcluster, "group", topic, 1);
        test_produce_msgs_easy_v(topic, 0, 0, 0, MSGCNT, 16,
                                 "bootstrap.servers", bootstraps, NULL);
        commit_offsets(bootstraps, topic, topic, 1, COMMITTED_OFFSET);

        rd_kafka_mock_start_request_tracking(mcluster);

        c = create_consumer(bootstraps, topic, NULL);
        wait_startup_coord_queries(mcluster, c, topic);

        /* Delay the reply until the coordinator moved. */
        rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 1, RD_KAFKAP_OffsetFetch, 1,
            RD_KAFKA_RESP_ERR_NOT_COORDINATOR, tmout_multip(2000));

        test_consumer_assign_partition("assign", c, topic, 0,
                                       RD_KAFKA_OFFSET_STORED);
        wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 1);

        /* The request, in flight, uses OffsetFetch v6: new connections, like
         * the one to broker 2, now negotiate v5. */
        TEST_CALL_ERR__(rd_kafka_mock_set_apiversion(
            mcluster, RD_KAFKAP_OffsetFetch, 0, 5));
        rd_kafka_mock_coordinator_set(mcluster, "group", topic, 2);

        consume_from_committed(c, 1);
        check_offsetfetch_moved(mcluster);

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        test_curr->is_fatal_cb = NULL;

        SUB_TEST_PASS();
}


/**
 * @brief rd_kafka_committed() retries a request-level \p err until it gets
 *        the committed offset, or returns RD_KAFKA_RESP_ERR__TIMED_OUT once
 *        its timeout expires.
 */
static void do_test_committed(rd_kafka_resp_err_t err) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_topic_partition_list_t *parts;
        rd_kafka_t *c;
        rd_kafka_resp_err_t ret;
        int j;

        SUB_TEST_QUICK("%s", rd_kafka_err2name(err));

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = test_mock_cluster_new(1, &bootstraps);
        rd_kafka_mock_topic_create(mcluster, topic, 1, 1);
        commit_offsets(bootstraps, topic, topic, 1, COMMITTED_OFFSET);

        c     = create_consumer(bootstraps, topic, NULL);
        parts = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(parts, topic, 0);

        for (j = 0; j < 3; j++)
                rd_kafka_mock_push_request_errors(
                    mcluster, RD_KAFKAP_OffsetFetch, 1, err);
        TEST_CALL_ERR__(rd_kafka_committed(c, parts, tmout_multip(10000)));
        TEST_ASSERT(parts->elems[0].offset == COMMITTED_OFFSET,
                    "Expected committed offset %d, got %" PRId64,
                    COMMITTED_OFFSET, parts->elems[0].offset);

        /* More errors than requests in the timeout: the backoff starts at
         * retry.backoff.ms (100) and doubles. */
        for (j = 0; j < 20; j++)
                rd_kafka_mock_push_request_errors(
                    mcluster, RD_KAFKAP_OffsetFetch, 1, err);
        ret = rd_kafka_committed(c, parts, 1000);
        TEST_ASSERT(ret == RD_KAFKA_RESP_ERR__TIMED_OUT,
                    "Expected rd_kafka_committed() to time out, got %s",
                    rd_kafka_err2name(ret));

        rd_kafka_topic_partition_list_destroy(parts);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @name The same errors on other paths: consumer groups, close() and
 *       unassign, long outages, disconnects, partitions without a committed
 *       offset, the legacy consumer.
 */

/**
 * @brief Create a mock cluster with \p broker_cnt brokers and \p topic with
 *        \p partition_cnt partitions of MSGCNT records each. Broker 1 is the
 *        coordinator of the group named \p topic, which has \p offset
 *        committed for the first \p committed_cnt partitions.
 */
static rd_kafka_mock_cluster_t *create_cluster(const char *topic,
                                               int broker_cnt,
                                               int partition_cnt,
                                               int committed_cnt,
                                               const char **bootstrapsp) {
        rd_kafka_mock_cluster_t *mcluster;
        int i;

        mcluster = test_mock_cluster_new(broker_cnt, bootstrapsp);
        rd_kafka_mock_topic_create(mcluster, topic, partition_cnt, 1);
        rd_kafka_mock_coordinator_set(mcluster, "group", topic, 1);
        /* Don't wait for more members on the first join. */
        rd_kafka_mock_group_initial_rebalance_delay_ms(mcluster, 0);
        for (i = 0; i < partition_cnt; i++)
                test_produce_msgs_easy_v(topic, 0, i, 0, MSGCNT, 16,
                                         "bootstrap.servers", *bootstrapsp,
                                         NULL);
        if (committed_cnt > 0)
                commit_offsets(*bootstrapsp, topic, topic, committed_cnt,
                               COMMITTED_OFFSET);

        return mcluster;
}


/**
 * @brief Create a consumer in \p group with extra configuration given as
 *        a NULL-terminated list of name, value pairs.
 */
static rd_kafka_t *
create_consumer_v(const char *bootstraps, const char *group, ...) {
        rd_kafka_conf_t *conf;
        rd_kafka_t *c;
        va_list ap;
        const char *name;

        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "group.id", group);
        test_conf_set(conf, "enable.auto.commit", "false");
        test_conf_set(conf, "auto.offset.reset", "error");
        /* The mock cluster waits for session.timeout.ms - 1s for the members
         * to rejoin: keep it short. */
        test_conf_set(conf, "session.timeout.ms", "3000");
        test_conf_set(conf, "heartbeat.interval.ms", "500");
        va_start(ap, group);
        while ((name = va_arg(ap, const char *)))
                test_conf_set(conf, name, va_arg(ap, const char *));
        va_end(ap);

        c = test_create_handle(RD_KAFKA_CONSUMER, conf);
        TEST_CALL_ERR__(rd_kafka_poll_set_consumer(c));
        return c;
}


/**
 * @brief Make the next \p cnt OffsetFetch requests fail with \p err.
 */
static void push_offsetfetch_errors(rd_kafka_mock_cluster_t *mcluster,
                                    rd_kafka_resp_err_t err,
                                    int cnt) {
        int i;
        for (i = 0; i < cnt; i++)
                rd_kafka_mock_push_request_errors(
                    mcluster, RD_KAFKAP_OffsetFetch, 1, err);
}


/**
 * @brief Poll \p c once: no error may be returned, and if a record is, its
 *        offset must be the next one of its partition in \p next_offset,
 *        which is updated.
 *
 * @returns the number of records consumed, 0 or 1.
 */
static int poll_one(rd_kafka_t *c, int64_t *next_offset, int partition_cnt) {
        rd_kafka_message_t *rkm = rd_kafka_consumer_poll(c, 50);

        if (!rkm)
                return 0;

        TEST_ASSERT(!rkm->err, "%s: unexpected consumer error: %s",
                    rd_kafka_name(c), rd_kafka_message_errstr(rkm));
        TEST_ASSERT(rkm->partition >= 0 && rkm->partition < partition_cnt,
                    "Unexpected partition %" PRId32, rkm->partition);
        TEST_ASSERT(rkm->offset == next_offset[rkm->partition],
                    "%s: partition %" PRId32 ": expected offset %" PRId64
                    ", got %" PRId64,
                    rd_kafka_name(c), rkm->partition,
                    next_offset[rkm->partition], rkm->offset);
        next_offset[rkm->partition]++;
        rd_kafka_message_destroy(rkm);

        return 1;
}


/**
 * @brief A consumer that uses subscribe() with \p assignor (NULL for the
 *        default, ignored by the consumer protocol) gets \p err_cnt
 *        request-level \p err on its first OffsetFetch requests, after
 *        joining the group. It must consume all its partitions from their
 *        committed offsets.
 */
static void
do_test_subscribe(rd_kafka_resp_err_t err, int err_cnt, const char *assignor) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;

        SUB_TEST_QUICK("%s x %d, %s", rd_kafka_err2name(err), err_cnt,
                       assignor);

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 2, 2, &bootstraps);
        push_offsetfetch_errors(mcluster, err, err_cnt);

        c = create_consumer_v(bootstraps, topic,
                              "partition.assignment.strategy", assignor, NULL);
        test_consumer_subscribe(c, topic);

        consume_from_committed(c, 2);

        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The coordinator moves from broker 1 to broker 2 while the
 *        OffsetFetch request sent after a subscribe() rebalance is in flight.
 */
static void do_test_subscribe_coord_moves(const char *assignor) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        int64_t next_offset[2] = {COMMITTED_OFFSET, COMMITTED_OFFSET};
        const int exp_cnt      = 2 * (MSGCNT - COMMITTED_OFFSET);
        int cnt                = 0;
        test_timing_t t_wait;

        SUB_TEST_QUICK("%s", assignor);

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 2, 2, 2, &bootstraps);
        rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 1, RD_KAFKAP_OffsetFetch, 1,
            RD_KAFKA_RESP_ERR_NOT_COORDINATOR, tmout_multip(2000));
        rd_kafka_mock_start_request_tracking(mcluster);

        c = create_consumer_v(bootstraps, topic,
                              "partition.assignment.strategy", assignor, NULL);
        test_consumer_subscribe(c, topic);

        TIMING_START(&t_wait, "WAIT_OFFSETFETCH");
        while (get_requests(mcluster, RD_KAFKAP_OffsetFetch, NULL, NULL, 0) <
               1) {
                TEST_ASSERT(TIMING_DURATION(&t_wait) <
                                (int64_t)tmout_multip(15000) * 1000,
                            "No OffsetFetch request sent");
                cnt += poll_one(c, next_offset, 2);
        }
        rd_kafka_mock_coordinator_set(mcluster, "group", topic, 2);

        TIMING_RESTART(&t_wait);
        while (cnt < exp_cnt) {
                TEST_ASSERT(TIMING_DURATION(&t_wait) <
                                (int64_t)tmout_multip(15000) * 1000,
                            "Consumed %d/%d records", cnt, exp_cnt);
                cnt += poll_one(c, next_offset, 2);
        }
        check_offsetfetch_moved(mcluster);

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief A second member joins while every OffsetFetch request fails with
 *        \p err, and the requests only succeed after the first member was
 *        asked to give up one of its two partitions: in the end each member
 *        must consume one partition from its committed offset.
 *
 * With an incremental rebalance the first member only gives up the partition
 * once it fetched the committed offset of the one it keeps.
 */
static void do_test_two_members(rd_kafka_resp_err_t err, const char *assignor) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c[2];
        int64_t next_offset[2][2] = {{COMMITTED_OFFSET, COMMITTED_OFFSET},
                                     {COMMITTED_OFFSET, COMMITTED_OFFSET}};
        rd_bool_t errors_on       = rd_true;
        rd_bool_t balanced        = rd_false;
        rd_bool_t done            = rd_false;
        const int timeout_ms      = tmout_multip(20000);
        test_timing_t t_wait;
        int i;

        SUB_TEST_QUICK("%s, %s", rd_kafka_err2name(err), assignor);

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 2, 2, &bootstraps);
        rd_kafka_mock_set_group_consumer_heartbeat_interval_ms(mcluster, 500);
        push_offsetfetch_errors(mcluster, err, 500);
        rd_kafka_mock_start_request_tracking(mcluster);

        c[0] = create_consumer_v(
            bootstraps, topic, "partition.assignment.strategy", assignor, NULL);
        test_consumer_subscribe(c[0], topic);

        /* The second member joins once the first one's OffsetFetch request
         * failed and was retried. */
        TIMING_START(&t_wait, "WAIT_OFFSETFETCH");
        while (get_requests(mcluster, RD_KAFKAP_OffsetFetch, NULL, NULL, 0) <
               2) {
                TEST_ASSERT(TIMING_DURATION(&t_wait) <
                                (int64_t)timeout_ms * 1000,
                            "OffsetFetch wasn't retried");
                poll_one(c[0], next_offset[0], 2);
        }
        TIMING_STOP(&t_wait);

        c[1] = create_consumer_v(
            bootstraps, topic, "partition.assignment.strategy", assignor, NULL);
        test_consumer_subscribe(c[1], topic);

        TIMING_START(&t_wait, "TWO_MEMBERS");
        while (!done) {
                int assigned_cnt[2];

                TEST_ASSERT(
                    TIMING_DURATION(&t_wait) < (int64_t)timeout_ms * 1000,
                    "Group %sbalanced, OffsetFetch %s, member 0 "
                    "consumed up to offsets %" PRId64 " and %" PRId64
                    ", member 1 up to %" PRId64 " and %" PRId64,
                    balanced ? "" : "not ", errors_on ? "failing" : "working",
                    next_offset[0][0], next_offset[0][1], next_offset[1][0],
                    next_offset[1][1]);

                done = !errors_on;
                for (i = 0; i < 2; i++) {
                        rd_kafka_topic_partition_list_t *parts;

                        poll_one(c[i], next_offset[i], 2);

                        TEST_CALL_ERR__(rd_kafka_assignment(c[i], &parts));
                        assigned_cnt[i] = parts->cnt;
                        if (parts->cnt != 1 ||
                            next_offset[i][parts->elems[0].partition] != MSGCNT)
                                done = rd_false;
                        rd_kafka_topic_partition_list_destroy(parts);
                }

                if (!balanced && assigned_cnt[0] == 1 && assigned_cnt[1] == 1) {
                        balanced = rd_true;
                        TEST_SAY("Group balanced while OffsetFetch is %s\n",
                                 errors_on ? "failing" : "working");
                }

                if (errors_on && TIMING_DURATION(&t_wait) >= 5 * 1000 * 1000) {
                        TEST_SAY("Stopping the OffsetFetch errors\n");
                        rd_kafka_mock_clear_request_errors(
                            mcluster, RD_KAFKAP_OffsetFetch);
                        errors_on = rd_false;
                }
        }
        TIMING_STOP(&t_wait);

        rd_kafka_mock_stop_request_tracking(mcluster);
        for (i = 0; i < 2; i++) {
                test_consumer_close(c[i]);
                rd_kafka_destroy(c[i]);
        }
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


typedef enum {
        ACTION_CLOSE,
        ACTION_DESTROY,
        ACTION_DESTROY_NO_CLOSE,
        ACTION_REASSIGN,
        ACTION_UNASSIGN_ASSIGN,
        ACTION_RESUBSCRIBE,
        ACTION__CNT
} action_t;

static const char *action_names[ACTION__CNT] = {
    "close",    "destroy",         "destroy without close",
    "reassign", "unassign+assign", "unsubscribe+subscribe"};

/**
 * @brief Perform \p action while the OffsetFetch request is in flight, or
 *        waiting to be retried if \p in_flight is false: it must not wait for
 *        the request, and a consumer that is still open must recover once the
 *        errors stop.
 */
static void do_test_action_during_errors(action_t action, rd_bool_t in_flight) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        rd_kafka_topic_partition_list_t *parts;
        test_timing_t t_action;
        size_t req_cnt;

        SUB_TEST_QUICK("%s, request %s", action_names[action],
                       in_flight ? "in flight" : "waiting to be retried");

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 1, 1, &bootstraps);
        if (in_flight)
                rd_kafka_mock_broker_push_request_error_rtts(
                    mcluster, 1, RD_KAFKAP_OffsetFetch, 1,
                    RD_KAFKA_RESP_ERR_NOT_COORDINATOR, 2000);
        push_offsetfetch_errors(mcluster, RD_KAFKA_RESP_ERR_NOT_COORDINATOR,
                                500);
        rd_kafka_mock_start_request_tracking(mcluster);

        /* Make sure the backoff is long enough to act during it. */
        c     = create_consumer_v(bootstraps, topic, "retry.backoff.ms", "500",
                                  NULL);
        parts = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(parts, topic, 0)->offset =
            RD_KAFKA_OFFSET_STORED;

        if (action == ACTION_RESUBSCRIBE)
                test_consumer_subscribe(c, topic);
        else
                test_consumer_assign("assign", c, parts);

        TIMING_START(&t_action, "WAIT_OFFSETFETCH");
        while (get_requests(mcluster, RD_KAFKAP_OffsetFetch, NULL, NULL, 0) <
               1) {
                rd_kafka_message_t *rkm = rd_kafka_consumer_poll(c, 10);
                TEST_ASSERT(!rkm, "Unexpected message or error: %s",
                            rd_kafka_message_errstr(rkm));
                TEST_ASSERT(TIMING_DURATION(&t_action) <
                                (int64_t)tmout_multip(15000) * 1000,
                            "No OffsetFetch request sent");
        }
        if (!in_flight)
                rd_usleep(100 * 1000, 0);

        TIMING_START(&t_action, "%s", action_names[action]);
        switch (action) {
        case ACTION_CLOSE:
                test_consumer_close(c);
                rd_kafka_destroy(c);
                c = NULL;
                break;
        case ACTION_DESTROY:
                rd_kafka_destroy(c);
                c = NULL;
                break;
        case ACTION_DESTROY_NO_CLOSE:
                rd_kafka_destroy_flags(c, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
                c = NULL;
                break;
        case ACTION_REASSIGN:
                test_consumer_assign("reassign", c, parts);
                break;
        case ACTION_UNASSIGN_ASSIGN:
                test_consumer_unassign("unassign", c);
                test_consumer_assign("assign again", c, parts);
                break;
        case ACTION_RESUBSCRIBE:
                TEST_CALL_ERR__(rd_kafka_unsubscribe(c));
                test_consumer_subscribe(c, topic);
                break;
        default:
                TEST_FAIL("Unknown action %d", action);
        }
        TIMING_STOP(&t_action);
        /* In flight, closing the connection has to wait for nothing: 2s is
         * the delay of the reply. */
        TIMING_ASSERT(&t_action, 0, tmout_multip(1500));

        if (c) {
                rd_sleep(1);
                rd_kafka_mock_clear_request_errors(mcluster,
                                                   RD_KAFKAP_OffsetFetch);
                consume_from_committed(c, 1);
                test_consumer_close(c);
                rd_kafka_destroy(c);
        }

        req_cnt = get_requests(mcluster, RD_KAFKAP_OffsetFetch, NULL, NULL, 0);
        TEST_SAY("%" PRIusz " OffsetFetch requests sent\n", req_cnt);
        TEST_ASSERT(req_cnt < 12,
                    "Expected fewer than 12 OffsetFetch requests, got %" PRIusz,
                    req_cnt);

        rd_kafka_topic_partition_list_destroy(parts);
        rd_kafka_mock_stop_request_tracking(mcluster);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief OffsetFetch fails \p err_cnt times in a row: the consumer must keep
 *        retrying, with a backoff that grows up to retry.backoff.max.ms, and
 *        recover.
 */
static void do_test_long_outage(rd_kafka_resp_err_t err, int err_cnt) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        int64_t *ts;
        size_t req_cnt, i;

        SUB_TEST_QUICK("%s x %d", rd_kafka_err2name(err), err_cnt);

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 1, 1, &bootstraps);
        push_offsetfetch_errors(mcluster, err, err_cnt);
        rd_kafka_mock_start_request_tracking(mcluster);

        c = create_consumer_v(bootstraps, topic, "retry.backoff.ms", "50",
                              "retry.backoff.max.ms", "100", NULL);
        test_consumer_assign_partition("assign", c, topic, 0,
                                       RD_KAFKA_OFFSET_STORED);
        consume_from_committed(c, 1);

        ts      = rd_calloc(err_cnt + 1, sizeof(*ts));
        req_cnt = get_requests(mcluster, RD_KAFKAP_OffsetFetch, ts, NULL,
                               err_cnt + 1);
        TEST_ASSERT(req_cnt == (size_t)err_cnt + 1,
                    "Expected %d OffsetFetch requests, got %" PRIusz,
                    err_cnt + 1, req_cnt);
        for (i = 1; i < req_cnt; i++)
                TEST_ASSERT((ts[i] - ts[i - 1]) / 1000 >= 25,
                            "OffsetFetch #%" PRIusz " was sent %" PRId64
                            "ms after the previous one, expected a backoff",
                            i, (ts[i] - ts[i - 1]) / 1000);
        rd_free(ts);

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The coordinator's connection closes, without a reply to OffsetFetch,
 *        after the assignment changed: the partitions must be queried again
 *        once the coordinator is back, or on the new coordinator if it moved.
 */
static void do_test_coord_down(rd_bool_t coord_moves) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;

        SUB_TEST_QUICK("%s", coord_moves ? "coordinator moves"
                                         : "same coordinator comes back");

        /* Disconnects are expected. */
        test_curr->is_fatal_cb = test_error_is_not_fatal_cb;

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 2, 2, 2, &bootstraps);
        rd_kafka_mock_partition_set_leader(mcluster, topic, 0, 2);
        rd_kafka_mock_partition_set_leader(mcluster, topic, 1, 2);
        /* The reply won't come before the broker goes down. */
        rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 1, RD_KAFKAP_OffsetFetch, 1, RD_KAFKA_RESP_ERR_NO_ERROR,
            10000);
        rd_kafka_mock_start_request_tracking(mcluster);

        c = create_consumer_v(bootstraps, topic, NULL);
        incremental_assign(c, topic, 0, rd_false);
        wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 1);
        incremental_assign(c, topic, 1, rd_false);

        TEST_CALL_ERR__(rd_kafka_mock_broker_set_down(mcluster, 1));
        if (coord_moves)
                rd_kafka_mock_coordinator_set(mcluster, "group", topic, 2);
        rd_usleep(500 * 1000, 0);
        if (!coord_moves)
                TEST_CALL_ERR__(rd_kafka_mock_broker_set_up(mcluster, 1));

        consume_from_committed(c, 2);

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);
        test_curr->is_fatal_cb = NULL;

        SUB_TEST_PASS();
}


/**
 * @brief As do_test_assignment_replaced() but the first request, which a
 *        second one superseded, times out: partition 0, which the second
 *        request queries, must be consumed.
 */
static void do_test_assignment_replaced_timed_out(void) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;

        SUB_TEST_QUICK();

        test_curr->is_fatal_cb = test_error_is_not_fatal_cb;

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 2, 2, &bootstraps);
        rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 1, RD_KAFKAP_OffsetFetch, 1, RD_KAFKA_RESP_ERR_NO_ERROR,
            4000);
        rd_kafka_mock_start_request_tracking(mcluster);

        c = create_consumer_v(bootstraps, topic, "socket.timeout.ms", "1500",
                              NULL);
        incremental_assign(c, topic, 1, rd_false);
        wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 1);
        incremental_assign(c, topic, 1, rd_true);
        incremental_assign(c, topic, 0, rd_false);
        wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 2);

        consume_from_committed(c, 1);

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);
        test_curr->is_fatal_cb = NULL;

        SUB_TEST_PASS();
}


/**
 * @brief Partition 1 has no committed offset: after the errors it must start
 *        from auto.offset.reset, and partition 0 from its committed offset.
 *
 * @param change_assignment if true partition 1 is added while the failing
 *        request is in flight, so it's queried again rather than retried.
 */
static void do_test_no_committed_offset(rd_bool_t change_assignment) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        int64_t next_offset[2] = {COMMITTED_OFFSET, 0};
        const int exp_cnt      = 2 * MSGCNT - COMMITTED_OFFSET;
        int cnt                = 0;
        test_timing_t t_consume;

        SUB_TEST_QUICK("%s", change_assignment ? "queried again" : "retried");

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 2, 1, &bootstraps);
        rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 1, RD_KAFKAP_OffsetFetch, 2,
            RD_KAFKA_RESP_ERR_NOT_COORDINATOR,
            change_assignment ? tmout_multip(2000) : 0,
            RD_KAFKA_RESP_ERR_NOT_COORDINATOR, 0);
        rd_kafka_mock_start_request_tracking(mcluster);

        c = create_consumer_v(bootstraps, topic, "auto.offset.reset",
                              "earliest", NULL);
        if (change_assignment) {
                incremental_assign(c, topic, 1, rd_false);
                wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 1);
                incremental_assign(c, topic, 0, rd_false);
        } else {
                rd_kafka_topic_partition_list_t *parts =
                    rd_kafka_topic_partition_list_new(2);
                rd_kafka_topic_partition_list_add_range(parts, topic, 0, 1);
                test_consumer_assign("assign", c, parts);
                rd_kafka_topic_partition_list_destroy(parts);
        }

        TIMING_START(&t_consume, "CONSUME");
        while (cnt < exp_cnt) {
                TEST_ASSERT(TIMING_DURATION(&t_consume) <
                                (int64_t)tmout_multip(10000) * 1000,
                            "Consumed %d/%d records", cnt, exp_cnt);
                cnt += poll_one(c, next_offset, 2);
        }

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief A partition assigned with an absolute offset must be consumed while
 *        the committed offset of the other one can't be fetched.
 */
static void do_test_explicit_offset_not_blocked(void) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        rd_kafka_topic_partition_list_t *parts;
        int64_t next_offset[2] = {2, COMMITTED_OFFSET};
        test_timing_t t_consume;

        SUB_TEST_QUICK();

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 2, 2, &bootstraps);
        push_offsetfetch_errors(mcluster, RD_KAFKA_RESP_ERR_NOT_COORDINATOR,
                                500);

        c     = create_consumer_v(bootstraps, topic, NULL);
        parts = rd_kafka_topic_partition_list_new(2);
        rd_kafka_topic_partition_list_add(parts, topic, 0)->offset = 2;
        rd_kafka_topic_partition_list_add(parts, topic, 1)->offset =
            RD_KAFKA_OFFSET_STORED;
        test_consumer_assign("assign", c, parts);
        rd_kafka_topic_partition_list_destroy(parts);

        TIMING_START(&t_consume, "CONSUME");
        while (next_offset[0] < MSGCNT) {
                TEST_ASSERT(TIMING_DURATION(&t_consume) <
                                (int64_t)tmout_multip(10000) * 1000,
                            "Partition 0 only consumed up to offset %" PRId64,
                            next_offset[0]);
                poll_one(c, next_offset, 2);
        }
        TEST_ASSERT(next_offset[1] == COMMITTED_OFFSET,
                    "Partition 1 consumed while OffsetFetch fails");

        rd_kafka_mock_clear_request_errors(mcluster, RD_KAFKAP_OffsetFetch);
        while (next_offset[1] < MSGCNT) {
                TEST_ASSERT(TIMING_DURATION(&t_consume) <
                                (int64_t)tmout_multip(20000) * 1000,
                            "Partition 1 only consumed up to offset %" PRId64,
                            next_offset[1]);
                poll_one(c, next_offset, 2);
        }

        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief Partition 0, being consumed with auto commit, is unassigned while
 *        the OffsetFetch request of partition 1 is in flight. The request
 *        fails while the final commit of partition 0 is outstanding, so
 *        partition 1 can't be queried until the commit is done.
 */
static void do_test_commit_outstanding(void) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        rd_kafka_topic_partition_list_t *parts;
        int64_t next_offset[2] = {COMMITTED_OFFSET, COMMITTED_OFFSET};
        test_timing_t t_consume;

        SUB_TEST_QUICK();

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 2, 2, &bootstraps);
        rd_kafka_mock_start_request_tracking(mcluster);

        c = create_consumer_v(bootstraps, topic, "enable.auto.commit", "true",
                              "auto.commit.interval.ms", "60000", NULL);
        incremental_assign(c, topic, 0, rd_false);
        TIMING_START(&t_consume, "CONSUME");
        while (next_offset[0] < MSGCNT) {
                TEST_ASSERT(TIMING_DURATION(&t_consume) <
                                (int64_t)tmout_multip(10000) * 1000,
                            "Partition 0 only consumed up to offset %" PRId64,
                            next_offset[0]);
                poll_one(c, next_offset, 2);
        }

        rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 1, RD_KAFKAP_OffsetFetch, 1,
            RD_KAFKA_RESP_ERR_NOT_COORDINATOR, 1000);
        rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 1, RD_KAFKAP_OffsetCommit, 1, RD_KAFKA_RESP_ERR_NO_ERROR,
            2000);
        incremental_assign(c, topic, 1, rd_false);
        wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 2);
        incremental_assign(c, topic, 0, rd_true);
        wait_requests(mcluster, RD_KAFKAP_OffsetCommit, 1);

        while (next_offset[1] < MSGCNT) {
                TEST_ASSERT(TIMING_DURATION(&t_consume) <
                                (int64_t)tmout_multip(20000) * 1000,
                            "Partition 1 only consumed up to offset %" PRId64,
                            next_offset[1]);
                poll_one(c, next_offset, 2);
        }

        parts = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(parts, topic, 0);
        TEST_CALL_ERR__(rd_kafka_committed(c, parts, tmout_multip(5000)));
        TEST_ASSERT(parts->elems[0].offset == MSGCNT,
                    "Expected committed offset %d, got %" PRId64, MSGCNT,
                    parts->elems[0].offset);
        rd_kafka_topic_partition_list_destroy(parts);

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The legacy consumer API fetches the committed offset on another path
 *        than assign(), which uses the same error actions: it must survive
 *        coordinator errors too.
 */
static void do_test_legacy_consumer(rd_kafka_resp_err_t err) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *rk;
        rd_kafka_conf_t *conf;
        rd_kafka_topic_t *rkt;
        int64_t next_offset = COMMITTED_OFFSET;
        size_t req_cnt;
        test_timing_t t_consume;

        SUB_TEST_QUICK("%s", rd_kafka_err2name(err));

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 1, 1, &bootstraps);
        push_offsetfetch_errors(mcluster, err, 3);

        test_conf_init(&conf, NULL, 30);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "group.id", topic);
        test_conf_set(conf, "auto.offset.reset", "error");
        rk  = test_create_handle(RD_KAFKA_CONSUMER, conf);
        rkt = rd_kafka_topic_new(rk, topic, NULL);
        TEST_ASSERT(rkt, "topic_new() failed: %s",
                    rd_kafka_err2str(rd_kafka_last_error()));
        TEST_ASSERT(!rd_kafka_consume_start(rkt, 0, RD_KAFKA_OFFSET_STORED),
                    "consume_start() failed: %s",
                    rd_kafka_err2str(rd_kafka_last_error()));

        TIMING_START(&t_consume, "CONSUME");
        while (next_offset < MSGCNT) {
                rd_kafka_message_t *rkm;

                TEST_ASSERT(TIMING_DURATION(&t_consume) <
                                (int64_t)tmout_multip(10000) * 1000,
                            "Only consumed up to offset %" PRId64, next_offset);
                rd_kafka_poll(rk, 0);
                rkm = rd_kafka_consume(rkt, 0, 100);
                if (!rkm)
                        continue;
                TEST_ASSERT(!rkm->err, "Unexpected consumer error: %s",
                            rd_kafka_message_errstr(rkm));
                TEST_ASSERT(rkm->offset == next_offset,
                            "Expected offset %" PRId64 ", got %" PRId64,
                            next_offset, rkm->offset);
                next_offset++;
                rd_kafka_message_destroy(rkm);
        }

        rd_kafka_consume_stop(rkt, 0);

        /* A stopped partition must not keep retrying: only the request in
         * flight or waiting for its backoff may still be sent. */
        push_offsetfetch_errors(mcluster, err, 500);
        rd_kafka_mock_start_request_tracking(mcluster);
        TEST_ASSERT(!rd_kafka_consume_start(rkt, 0, RD_KAFKA_OFFSET_STORED),
                    "consume_start() failed: %s",
                    rd_kafka_err2str(rd_kafka_last_error()));
        wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 2);
        rd_kafka_consume_stop(rkt, 0);
        req_cnt = get_requests(mcluster, RD_KAFKAP_OffsetFetch, NULL, NULL, 0);
        rd_sleep(3);
        req_cnt = get_requests(mcluster, RD_KAFKAP_OffsetFetch, NULL, NULL, 0) -
                  req_cnt;
        TEST_ASSERT(req_cnt <= 1,
                    "%" PRIusz
                    " OffsetFetch requests sent for a stopped "
                    "partition",
                    req_cnt);
        rd_kafka_mock_stop_request_tracking(mcluster);

        rd_kafka_topic_destroy(rkt);
        rd_kafka_destroy(rk);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The legacy consumer pauses and resumes a partition, more than once,
 *        while it waits for the committed offset: it must still start from
 *        the committed offset, not from auto.offset.reset, and not get stuck.
 *        The same after it consumed, stopped, which commits, and started
 *        again.
 */
static void do_test_legacy_pause_resume(rd_kafka_resp_err_t err) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *rk;
        rd_kafka_conf_t *conf;
        rd_kafka_topic_t *rkt;
        rd_kafka_topic_partition_list_t *parts;
        int start, i;

        SUB_TEST_QUICK("%s", rd_kafka_err2name(err));

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 1, 1, &bootstraps);
        rd_kafka_mock_start_request_tracking(mcluster);

        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "group.id", topic);
        test_conf_set(conf, "auto.offset.reset", "earliest");
        rk  = test_create_handle(RD_KAFKA_CONSUMER, conf);
        rkt = rd_kafka_topic_new(rk, topic, NULL);
        TEST_ASSERT(rkt, "topic_new() failed: %s",
                    rd_kafka_err2str(rd_kafka_last_error()));
        parts = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(parts, topic, 0);

        for (start = 1; start <= 2; start++) {
                const int64_t exp_offset = COMMITTED_OFFSET + start - 1;
                rd_kafka_message_t *rkm  = NULL;
                test_timing_t t_consume;

                push_offsetfetch_errors(mcluster, err, 500);
                rd_kafka_mock_clear_requests(mcluster);

                TEST_ASSERT(
                    !rd_kafka_consume_start(rkt, 0, RD_KAFKA_OFFSET_STORED),
                    "consume_start() failed: %s",
                    rd_kafka_err2str(rd_kafka_last_error()));
                wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 2);

                for (i = 0; i < 3; i++) {
                        TEST_CALL_ERR__(rd_kafka_pause_partitions(rk, parts));
                        TEST_CALL_ERR__(rd_kafka_resume_partitions(rk, parts));
                        rd_usleep(100 * 1000, 0);
                }
                rd_kafka_mock_clear_request_errors(mcluster,
                                                   RD_KAFKAP_OffsetFetch);

                TIMING_START(&t_consume, "CONSUME");
                while (!rkm) {
                        TEST_ASSERT(
                            TIMING_DURATION(&t_consume) <
                                (int64_t)tmout_multip(10000) * 1000,
                            "The partition isn't consumed after start #%d",
                            start);
                        rd_kafka_poll(rk, 0);
                        rkm = rd_kafka_consume(rkt, 0, 100);
                }
                TIMING_STOP(&t_consume);
                TEST_ASSERT(!rkm->err, "Unexpected consumer error: %s",
                            rd_kafka_message_errstr(rkm));
                TEST_ASSERT(rkm->offset == exp_offset,
                            "Expected offset %" PRId64
                            " after start #%d, got %" PRId64,
                            exp_offset, start, rkm->offset);
                rd_kafka_message_destroy(rkm);
                rd_kafka_consume_stop(rkt, 0);
        }

        rd_kafka_topic_partition_list_destroy(parts);
        rd_kafka_mock_stop_request_tracking(mcluster);
        rd_kafka_topic_destroy(rkt);
        rd_kafka_destroy(rk);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The coordinator doesn't support OffsetFetch: the consumer must raise
 *        the error for each query, one per retry.backoff.max.ms (1s), without
 *        crashing (#4789) or sending queries in a loop.
 */
static void do_test_offsetfetch_unsupported(void) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        int err_cnt = 0;
        test_timing_t t_poll;

        SUB_TEST_QUICK();

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 1, 1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_set_apiversion(
            mcluster, RD_KAFKAP_OffsetFetch, -1, -1));

        c = create_consumer_v(bootstraps, topic, NULL);
        test_consumer_assign_partition("assign", c, topic, 0,
                                       RD_KAFKA_OFFSET_STORED);

        TIMING_START(&t_poll, "POLL");
        while (TIMING_DURATION(&t_poll) < (int64_t)tmout_multip(3000) * 1000) {
                rd_kafka_message_t *rkm = rd_kafka_consumer_poll(c, 100);
                if (!rkm)
                        continue;
                TEST_ASSERT(rkm->err == RD_KAFKA_RESP_ERR__UNSUPPORTED_FEATURE,
                            "Expected _UNSUPPORTED_FEATURE, got %s",
                            rd_kafka_message_errstr(rkm));
                TEST_SAY("Expected error: %s\n", rd_kafka_message_errstr(rkm));
                err_cnt++;
                rd_kafka_message_destroy(rkm);
        }
        TEST_ASSERT(err_cnt >= 1 && err_cnt <= tmout_multip(3000) / 1000 + 1,
                    "Expected 1 to %d errors, got %d",
                    tmout_multip(3000) / 1000 + 1, err_cnt);

        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief A transaction blocks the committed offset (UNSTABLE_OFFSET_COMMIT,
 *        returned to read_committed consumers) while the coordinator also
 *        fails: both errors must be retried on the same request.
 */
static void do_test_unstable_and_coord_errors(void) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        size_t req_cnt;

        SUB_TEST_QUICK();

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 2, 2, &bootstraps);
        rd_kafka_mock_push_request_errors(
            mcluster, RD_KAFKAP_OffsetFetch, 5,
            RD_KAFKA_RESP_ERR_UNSTABLE_OFFSET_COMMIT,
            RD_KAFKA_RESP_ERR_NOT_COORDINATOR,
            RD_KAFKA_RESP_ERR_UNSTABLE_OFFSET_COMMIT,
            RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS,
            RD_KAFKA_RESP_ERR_UNSTABLE_OFFSET_COMMIT);
        rd_kafka_mock_start_request_tracking(mcluster);

        c = create_consumer_v(bootstraps, topic, "isolation.level",
                              "read_committed", NULL);
        test_consumer_subscribe(c, topic);
        consume_from_committed(c, 2);

        req_cnt = get_requests(mcluster, RD_KAFKAP_OffsetFetch, NULL, NULL, 0);
        TEST_ASSERT(req_cnt == 6,
                    "Expected 6 OffsetFetch requests, got %" PRIusz, req_cnt);

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The first OffsetFetch requests fail with a request-level \p err that
 *        isn't retriable, which a broker returns without any partition: it's
 *        raised to the application, but the partition must not stay on the
 *        queried list. It must be queried again, after a backoff since the
 *        error may be permanent, and consumed once the cause is fixed. So must
 *        a partition assigned later.
 */
static void do_test_permanent_error(rd_kafka_resp_err_t err) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        int64_t ts[8];
        const int exp_err_cnt = 3;
        int err_cnt           = 0;
        size_t req_cnt, i;
        test_timing_t t_errors;

        SUB_TEST_QUICK("%s", rd_kafka_err2name(err));

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 2, 2, &bootstraps);
        push_offsetfetch_errors(mcluster, err, exp_err_cnt);
        rd_kafka_mock_start_request_tracking(mcluster);

        c = create_consumer_v(bootstraps, topic, "retry.backoff.max.ms", "500",
                              NULL);
        incremental_assign(c, topic, 0, rd_false);

        TIMING_START(&t_errors, "WAIT_ERRORS");
        while (err_cnt < exp_err_cnt) {
                rd_kafka_message_t *rkm = rd_kafka_consumer_poll(c, 100);

                TEST_ASSERT(TIMING_DURATION(&t_errors) <
                                (int64_t)tmout_multip(10000) * 1000,
                            "Expected %d errors, got %d: the partition isn't "
                            "queried again",
                            exp_err_cnt, err_cnt);
                if (!rkm)
                        continue;
                TEST_ASSERT(rkm->err == err, "Expected %s, got %s",
                            rd_kafka_err2name(err),
                            rd_kafka_message_errstr(rkm));
                TEST_ASSERT(
                    strstr(rd_kafka_message_errstr(rkm), "for 1 partition(s)"),
                    "Expected an error for 1 partition, got: %s",
                    rd_kafka_message_errstr(rkm));
                err_cnt++;
                rd_kafka_message_destroy(rkm);
        }
        TIMING_STOP(&t_errors);

        incremental_assign(c, topic, 1, rd_false);
        consume_from_committed(c, 2);

        req_cnt = get_requests(mcluster, RD_KAFKAP_OffsetFetch, ts, NULL,
                               RD_ARRAYSIZE(ts));
        TEST_ASSERT(
            req_cnt > (size_t)exp_err_cnt && req_cnt <= RD_ARRAYSIZE(ts),
            "Unexpected number of OffsetFetch requests: %" PRIusz, req_cnt);
        for (i = 1; i < (size_t)exp_err_cnt; i++)
                TEST_ASSERT((ts[i] - ts[i - 1]) / 1000 >= 400,
                            "OffsetFetch #%" PRIusz " was sent %" PRId64
                            "ms after the previous one, expected 500ms",
                            i, (ts[i] - ts[i - 1]) / 1000);

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief While OffsetFetch fails with an error that may be permanent, the
 *        application keeps committing. A finished commit serves the
 *        assignment: this must not send the next OffsetFetch request, and
 *        raise the next error, before the backoff has passed.
 */
static void do_test_permanent_error_commits(void) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        rd_kafka_topic_partition_list_t *offsets;
        int64_t ts[16];
        size_t req_cnt, i;
        int commit_cnt     = 0;
        rd_bool_t consumed = rd_false;
        test_timing_t t_commits, t_consume;

        SUB_TEST_QUICK();

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 2, 2, &bootstraps);
        push_offsetfetch_errors(
            mcluster, RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED, 1000);
        rd_kafka_mock_start_request_tracking(mcluster);

        c = create_consumer_v(bootstraps, topic, "retry.backoff.max.ms", "500",
                              NULL);
        incremental_assign(c, topic, 0, rd_false);

        offsets = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(offsets, topic, 1)->offset =
            COMMITTED_OFFSET;

        TIMING_START(&t_commits, "COMMITS");
        while (TIMING_DURATION(&t_commits) < 2000 * 1000) {
                rd_kafka_message_t *rkm;

                TEST_CALL_ERR__(rd_kafka_commit(c, offsets, 0 /*sync*/));
                commit_cnt++;

                rkm = rd_kafka_consumer_poll(c, 10);
                if (!rkm)
                        continue;
                TEST_ASSERT(rkm->err ==
                                RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED,
                            "Unexpected message or error: %s",
                            rd_kafka_message_errstr(rkm));
                rd_kafka_message_destroy(rkm);
        }
        TIMING_STOP(&t_commits);
        rd_kafka_topic_partition_list_destroy(offsets);

        req_cnt = get_requests(mcluster, RD_KAFKAP_OffsetFetch, ts, NULL,
                               RD_ARRAYSIZE(ts));
        TEST_SAY("%" PRIusz " OffsetFetch requests during %d commits\n",
                 req_cnt, commit_cnt);
        TEST_ASSERT(req_cnt >= 2 && req_cnt <= RD_ARRAYSIZE(ts),
                    "Unexpected number of OffsetFetch requests: %" PRIusz,
                    req_cnt);
        for (i = 1; i < req_cnt; i++)
                TEST_ASSERT((ts[i] - ts[i - 1]) / 1000 >= 400,
                            "OffsetFetch #%" PRIusz " was sent %" PRId64
                            "ms after the previous one, expected 500ms",
                            i, (ts[i] - ts[i - 1]) / 1000);

        /* The cause is fixed: past the errors already raised, if any, the
         * partition is consumed. */
        rd_kafka_mock_clear_request_errors(mcluster, RD_KAFKAP_OffsetFetch);
        TIMING_START(&t_consume, "CONSUME");
        while (!consumed) {
                rd_kafka_message_t *rkm = rd_kafka_consumer_poll(c, 100);

                TEST_ASSERT(TIMING_DURATION(&t_consume) <
                                (int64_t)tmout_multip(10000) * 1000,
                            "The partition isn't consumed");
                if (!rkm)
                        continue;
                if (!rkm->err) {
                        TEST_ASSERT(rkm->offset == COMMITTED_OFFSET,
                                    "Expected offset %d, got %" PRId64,
                                    COMMITTED_OFFSET, rkm->offset);
                        consumed = rd_true;
                }
                rd_kafka_message_destroy(rkm);
        }
        TIMING_STOP(&t_consume);

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The backoff after an error that may be permanent only applies to the
 *        current assignment: when the assignment changes, its partitions must
 *        be queried at once.
 */
static void do_test_permanent_error_new_assignment(rd_bool_t incremental) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        rd_kafka_message_t *rkm = NULL;
        test_timing_t t_consume;

        SUB_TEST_QUICK("%s", incremental ? "incremental" : "unassign");

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 2, 2, &bootstraps);
        push_offsetfetch_errors(
            mcluster, RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED, 1);

        c = create_consumer_v(bootstraps, topic, "retry.backoff.max.ms",
                              "30000", NULL);
        incremental_assign(c, topic, 0, rd_false);
        TIMING_START(&t_consume, "ERROR");
        while (!rkm) {
                TEST_ASSERT(TIMING_DURATION(&t_consume) <
                                (int64_t)tmout_multip(10000) * 1000,
                            "No error raised");
                rkm = rd_kafka_consumer_poll(c, 100);
        }
        TIMING_STOP(&t_consume);
        TEST_ASSERT(rkm->err == RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED,
                    "Unexpected message or error: %s",
                    rd_kafka_message_errstr(rkm));
        rd_kafka_message_destroy(rkm);

        /* Times out before the backoff has passed. */
        if (incremental) {
                incremental_assign(c, topic, 1, rd_false);
                consume_from_committed(c, 2);
        } else {
                test_consumer_unassign("unassign", c);
                test_consumer_assign_partition("assign", c, topic, 0,
                                               RD_KAFKA_OFFSET_STORED);
                consume_from_committed(c, 1);
        }

        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/** If set hostnames can't be resolved. */
static rd_atomic32_t resolve_fails;

static int failing_resolve_cb(const char *node,
                              const char *service,
                              const struct addrinfo *hints,
                              struct addrinfo **res,
                              void *opaque) {
        if (!node) {
                freeaddrinfo(*res);
                return 0;
        }

        if (rd_atomic32_get(&resolve_fails))
                return EAI_NONAME;

        return getaddrinfo(node, service, hints, res);
}

/**
 * @brief The coordinator goes down while the OffsetFetch request is in flight
 *        and its hostname can't be resolved until it's back, as when a
 *        Kubernetes pod restarts. The request, waiting to be retried, fails
 *        with _RESOLVE: this must not crash (#4789) and the partitions must be
 *        consumed once the coordinator is back.
 */
static void do_test_coord_resolve_failure(void) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_conf_t *conf;
        rd_kafka_t *c;
        size_t req_cnt;

        SUB_TEST_QUICK();

        /* Disconnects are expected. */
        test_curr->is_fatal_cb = test_error_is_not_fatal_cb;

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 2, 2, 2, &bootstraps);
        rd_kafka_mock_partition_set_leader(mcluster, topic, 0, 2);
        rd_kafka_mock_partition_set_leader(mcluster, topic, 1, 2);

        rd_atomic32_init(&resolve_fails, 0);
        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "enable.auto.commit", "false");
        test_conf_set(conf, "auto.offset.reset", "error");
        /* Resolve the hostname for each connection. */
        test_conf_set(conf, "broker.address.ttl", "0");
        rd_kafka_conf_set_resolve_cb(conf, failing_resolve_cb);
        c = test_create_consumer(topic, NULL, conf, NULL);

        rd_kafka_mock_start_request_tracking(mcluster);
        wait_startup_coord_queries(mcluster, c, topic);

        /* The reply won't come before the broker goes down. */
        rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 1, RD_KAFKAP_OffsetFetch, 1, RD_KAFKA_RESP_ERR_NO_ERROR,
            10000);
        incremental_assign(c, topic, 0, rd_false);
        wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 1);

        rd_atomic32_set(&resolve_fails, 1);
        TEST_CALL_ERR__(rd_kafka_mock_broker_set_down(mcluster, 1));
        rd_sleep(3);
        rd_atomic32_set(&resolve_fails, 0);
        TEST_CALL_ERR__(rd_kafka_mock_broker_set_up(mcluster, 1));

        incremental_assign(c, topic, 1, rd_false);
        consume_from_committed(c, 2);

        req_cnt = get_requests(mcluster, RD_KAFKAP_OffsetFetch, NULL, NULL, 0);
        TEST_ASSERT(req_cnt <= 5,
                    "Expected at most 5 OffsetFetch requests, got %" PRIusz,
                    req_cnt);

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);
        test_curr->is_fatal_cb = NULL;

        SUB_TEST_PASS();
}


/**
 * @brief While the OffsetFetch request of a partition is in flight, the
 *        partition is unassigned, a higher offset is committed and the
 *        partition is assigned again, which sends a second request. The reply
 *        to the first one, with the old offset, must be ignored.
 */
static void do_test_superseded_reply(void) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_t *c;
        int64_t next_offset[1] = {COMMITTED_OFFSET + 3};
        test_timing_t t_consume;

        SUB_TEST_QUICK();

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 1, 1, &bootstraps);

        c = create_consumer_v(bootstraps, topic, NULL);
        rd_kafka_mock_start_request_tracking(mcluster);
        wait_startup_coord_queries(mcluster, c, topic);

        rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 1, RD_KAFKAP_OffsetFetch, 2, RD_KAFKA_RESP_ERR_NO_ERROR,
            tmout_multip(3000), RD_KAFKA_RESP_ERR_NO_ERROR, tmout_multip(3000));
        incremental_assign(c, topic, 0, rd_false);
        wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 1);
        incremental_assign(c, topic, 0, rd_true);
        commit_offsets(bootstraps, topic, topic, 1, next_offset[0]);
        incremental_assign(c, topic, 0, rd_false);

        TIMING_START(&t_consume, "CONSUME");
        while (next_offset[0] < MSGCNT) {
                TEST_ASSERT(TIMING_DURATION(&t_consume) <
                                (int64_t)tmout_multip(10000) * 1000,
                            "Only consumed up to offset %" PRId64,
                            next_offset[0]);
                poll_one(c, next_offset, 1);
        }

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/** rd_kafka_committed() call made from another thread. */
struct committed_call {
        rd_kafka_t *c;
        const char *topic;
        int timeout_ms;
        rd_kafka_resp_err_t err;
        int64_t offset;
        rd_atomic32_t done;
};

static int committed_thread_main(void *arg) {
        struct committed_call *call = arg;
        rd_kafka_topic_partition_list_t *parts =
            rd_kafka_topic_partition_list_new(1);

        rd_kafka_topic_partition_list_add(parts, call->topic, 0);
        call->err    = rd_kafka_committed(call->c, parts, call->timeout_ms);
        call->offset = parts->elems[0].offset;
        rd_kafka_topic_partition_list_destroy(parts);
        rd_atomic32_set(&call->done, 1);

        return 0;
}

/**
 * @brief Wait for the rd_kafka_committed() \p call to return.
 */
static void
wait_committed(thrd_t thrd, struct committed_call *call, int timeout_ms) {
        test_timing_t t_wait;

        TIMING_START(&t_wait, "WAIT_COMMITTED");
        while (!rd_atomic32_get(&call->done)) {
                TEST_ASSERT(
                    TIMING_DURATION(&t_wait) < (int64_t)timeout_ms * 1000,
                    "rd_kafka_committed() didn't return in %dms", timeout_ms);
                rd_usleep(10 * 1000, 0);
        }
        TIMING_STOP(&t_wait);
        TEST_ASSERT(thrd_join(thrd, NULL) == thrd_success,
                    "thrd_join() failed");
        TEST_SAY("rd_kafka_committed() returned %s\n",
                 rd_kafka_err2name(call->err));
}

/**
 * @brief The consumer is closed while another thread is in
 *        rd_kafka_committed() without a timeout, retrying \p err: the call
 *        must return instead of waiting forever or for socket.timeout.ms.
 *
 * @param err the request-level error, or __TRANSPORT if the coordinator is
 *            down.
 */
static void do_test_committed_closed(rd_kafka_resp_err_t err) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        struct committed_call call = {NULL};
        thrd_t thrd;

        SUB_TEST_QUICK("%s", rd_kafka_err2name(err));

        test_curr->is_fatal_cb = test_error_is_not_fatal_cb;

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 1, 1, &bootstraps);
        if (err == RD_KAFKA_RESP_ERR__TRANSPORT)
                TEST_CALL_ERR__(rd_kafka_mock_broker_set_down(mcluster, 1));
        else
                push_offsetfetch_errors(mcluster, err, 500);
        rd_kafka_mock_start_request_tracking(mcluster);

        call.c          = create_consumer(bootstraps, topic, NULL);
        call.topic      = topic;
        call.timeout_ms = -1;
        rd_atomic32_init(&call.done, 0);
        TEST_ASSERT(thrd_create(&thrd, committed_thread_main, &call) ==
                        thrd_success,
                    "thrd_create() failed");
        if (err == RD_KAFKA_RESP_ERR__TRANSPORT)
                rd_sleep(1);
        else
                wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 2);
        TEST_ASSERT(!rd_atomic32_get(&call.done),
                    "rd_kafka_committed() returned %s before close",
                    rd_kafka_err2name(call.err));

        test_consumer_close(call.c);
        wait_committed(thrd, &call, tmout_multip(5000));
        TEST_ASSERT(call.err == RD_KAFKA_RESP_ERR__DESTROY,
                    "Expected __DESTROY, got %s", rd_kafka_err2name(call.err));

        rd_kafka_mock_stop_request_tracking(mcluster);
        rd_kafka_destroy(call.c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


static int committed_loop_thread_main(void *arg) {
        struct committed_call *call = arg;
        rd_kafka_topic_partition_list_t *parts =
            rd_kafka_topic_partition_list_new(1);

        rd_kafka_topic_partition_list_add(parts, call->topic, 0);
        do {
                call->err =
                    rd_kafka_committed(call->c, parts, call->timeout_ms);
        } while (!call->err);
        rd_kafka_topic_partition_list_destroy(parts);
        rd_atomic32_set(&call->done, 1);

        return 0;
}

/**
 * @brief Same as do_test_committed_closed() without errors: a call made just
 *        when the consumer finishes closing must return as well.
 */
static void do_test_committed_close_race(void) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        struct committed_call calls[4];
        thrd_t thrds[RD_ARRAYSIZE(calls)];
        int i, j;

        SUB_TEST_QUICK();

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 1, 1, 1, &bootstraps);

        for (i = 0; i < 40; i++) {
                rd_kafka_t *c = create_consumer(bootstraps, topic, NULL);

                for (j = 0; j < (int)RD_ARRAYSIZE(calls); j++) {
                        memset(&calls[j], 0, sizeof(calls[j]));
                        calls[j].c          = c;
                        calls[j].topic      = topic;
                        calls[j].timeout_ms = -1;
                        rd_atomic32_init(&calls[j].done, 0);
                        TEST_ASSERT(thrd_create(&thrds[j],
                                                committed_loop_thread_main,
                                                &calls[j]) == thrd_success,
                                    "thrd_create() failed");
                }

                rd_usleep(jitter(10, 50) * 1000, 0);
                rd_kafka_consumer_close(c);
                for (j = 0; j < (int)RD_ARRAYSIZE(calls); j++)
                        wait_committed(thrds[j], &calls[j], tmout_multip(5000));
                rd_kafka_destroy(c);
        }

        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief Same as do_test_coord_moves_older_version() for
 *        rd_kafka_committed().
 */
static void do_test_committed_older_version(void) {
        const char *topic;
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        struct committed_call call = {NULL};
        thrd_t thrd;

        SUB_TEST_QUICK();

        test_curr->is_fatal_cb = test_error_is_not_fatal_cb;

        topic    = test_mk_topic_name(__FUNCTION__, 1);
        mcluster = create_cluster(topic, 2, 1, 1, &bootstraps);
        rd_kafka_mock_start_request_tracking(mcluster);

        call.c          = create_consumer_v(bootstraps, topic, NULL);
        call.topic      = topic;
        call.timeout_ms = tmout_multip(10000);
        rd_atomic32_init(&call.done, 0);
        wait_startup_coord_queries(mcluster, call.c, topic);

        /* Delay the reply until the coordinator moved. */
        rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 1, RD_KAFKAP_OffsetFetch, 1,
            RD_KAFKA_RESP_ERR_NOT_COORDINATOR, tmout_multip(2000));
        TEST_ASSERT(thrd_create(&thrd, committed_thread_main, &call) ==
                        thrd_success,
                    "thrd_create() failed");
        wait_requests(mcluster, RD_KAFKAP_OffsetFetch, 1);

        TEST_CALL_ERR__(rd_kafka_mock_set_apiversion(
            mcluster, RD_KAFKAP_OffsetFetch, 0, 5));
        rd_kafka_mock_coordinator_set(mcluster, "group", topic, 2);

        wait_committed(thrd, &call, tmout_multip(15000));
        TEST_CALL_ERR__(call.err);
        TEST_ASSERT(call.offset == COMMITTED_OFFSET,
                    "Expected committed offset %d, got %" PRId64,
                    COMMITTED_OFFSET, call.offset);

        rd_kafka_mock_stop_request_tracking(mcluster);
        test_consumer_close(call.c);
        rd_kafka_destroy(call.c);
        test_mock_cluster_destroy(mcluster);
        test_curr->is_fatal_cb = NULL;

        SUB_TEST_PASS();
}


int main_0200_offsetfetch_not_coord_mock(int argc, char **argv) {
        int action;

        TEST_SKIP_MOCK_CLUSTER(0);

        do_test_coord_err_retried(RD_KAFKA_RESP_ERR_NOT_COORDINATOR, 3);

        do_test_assignment_changed(RD_KAFKA_RESP_ERR_NOT_COORDINATOR);
        do_test_assignment_changed(RD_KAFKA_RESP_ERR__TIMED_OUT);
        do_test_assignment_changed(RD_KAFKA_RESP_ERR_UNSTABLE_OFFSET_COMMIT);
        do_test_assignment_replaced();
        do_test_assignment_replaced_timed_out();
        do_test_superseded_reply();

        do_test_coord_moves();
        do_test_coord_moves_older_version();
        do_test_coord_down(rd_false);
        do_test_coord_down(rd_true);
        do_test_coord_resolve_failure();

        do_test_committed(RD_KAFKA_RESP_ERR_NOT_COORDINATOR);
        do_test_committed_closed(RD_KAFKA_RESP_ERR_NOT_COORDINATOR);
        do_test_committed_closed(RD_KAFKA_RESP_ERR__TRANSPORT);
        do_test_committed_close_race();
        do_test_committed_older_version();

        do_test_subscribe(RD_KAFKA_RESP_ERR_NOT_COORDINATOR, 3,
                          "cooperative-sticky");
        do_test_subscribe_coord_moves("cooperative-sticky");
        do_test_two_members(RD_KAFKA_RESP_ERR_NOT_COORDINATOR,
                            "cooperative-sticky");

        for (action = 0; action < ACTION__CNT; action++) {
                do_test_action_during_errors(action, rd_true);
                do_test_action_during_errors(action, rd_false);
        }

        do_test_no_committed_offset(rd_false);
        do_test_no_committed_offset(rd_true);
        do_test_explicit_offset_not_blocked();
        do_test_commit_outstanding();
        do_test_offsetfetch_unsupported();
        do_test_unstable_and_coord_errors();
        do_test_permanent_error(RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED);
        do_test_permanent_error_commits();
        do_test_permanent_error_new_assignment(rd_false);
        do_test_permanent_error_new_assignment(rd_true);
        do_test_legacy_consumer(RD_KAFKA_RESP_ERR_NOT_COORDINATOR);
        do_test_legacy_pause_resume(RD_KAFKA_RESP_ERR_NOT_COORDINATOR);

        /* Quick mode runs each scenario once: skip the other errors and
         * assignors. */
        if (test_quick)
                return 0;

        do_test_coord_err_retried(RD_KAFKA_RESP_ERR_NOT_COORDINATOR, 1);
        do_test_coord_err_retried(RD_KAFKA_RESP_ERR_COORDINATOR_NOT_AVAILABLE,
                                  3);
        do_test_coord_err_retried(
            RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS, 3);
        do_test_assignment_changed(RD_KAFKA_RESP_ERR_COORDINATOR_NOT_AVAILABLE);
        do_test_assignment_changed(
            RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS);
        do_test_committed(RD_KAFKA_RESP_ERR_COORDINATOR_NOT_AVAILABLE);
        do_test_committed(RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS);
        do_test_committed_closed(
            RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS);
        do_test_subscribe(RD_KAFKA_RESP_ERR_NOT_COORDINATOR, 3, "range");
        do_test_subscribe(RD_KAFKA_RESP_ERR_COORDINATOR_NOT_AVAILABLE, 3,
                          "cooperative-sticky");
        do_test_subscribe(RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS, 3,
                          "cooperative-sticky");
        do_test_subscribe_coord_moves("range");
        do_test_two_members(RD_KAFKA_RESP_ERR_NOT_COORDINATOR, "range");
        do_test_long_outage(RD_KAFKA_RESP_ERR_NOT_COORDINATOR, 50);
        do_test_legacy_consumer(RD_KAFKA_RESP_ERR_COORDINATOR_NOT_AVAILABLE);
        do_test_legacy_pause_resume(
            RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS);
        do_test_permanent_error(RD_KAFKA_RESP_ERR_UNKNOWN);

        return 0;
}
