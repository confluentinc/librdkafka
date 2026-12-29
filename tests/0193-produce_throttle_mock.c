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

#include <stdarg.h>

#include "test.h"
#include "../src/rdkafka_proto.h"

/**
 * @name KIP-219: a producer does not send ProduceRequests to a broker while
 *       the broker throttles the connection, and the other requests sent
 *       to it do not time out behind the mute.
 *
 * The implementation is partial: for a producer only the ProduceRequests are
 * held back, the other request types are still sent to the connection that
 * the broker has muted. Their timeouts are extended while the broker throttles,
 * instead of the requests being held back as well.
 *
 * A mock broker answers a throttled request right away and then stops
 * reading from the connection for the throttle time, as a Kafka broker does,
 * see rd_kafka_mock_broker_push_request_throttle().
 *
 * The mock broker mutes the connection itself, so the time at which a request
 * arrives at it can't tell whether the client held it back or sent it right
 * away. The tests look at what the client does instead: the time at which it
 * logs that a ProduceRequest was sent, and the delivery reports.
 */

#define EVENTS_MAX 64

/** Margin for the clocks of the log callback and of the test. */
#define SLACK_US ((int64_t)tmout_multip(150) * 1000)

/**
 * @returns the margin for a throttle of \p throttle_ms: SLACK_US, but at most
 *          half of it, or a request sent right away would be within it.
 */
static int64_t slack_us(int throttle_ms) {
        return RD_MIN(SLACK_US, (int64_t)throttle_ms * 1000 / 2);
}

/**
 * The log callback is called by the thread that logs, the broker threads and
 * the main thread, so events is only accessed with events_lock held.
 */
static mtx_t events_lock;

/** What the client logged */
static struct {
        int64_t sent_ts[EVENTS_MAX]; /**< When each ProduceRequest was sent */
        int sent_ver[EVENTS_MAX];    /**< and its version */
        int sent_broker[EVENTS_MAX]; /**< and the id of the broker */
        int sent_cnt;
        int reqtmout_cnt; /**< Requests that timed out */
        int bump_cnt;     /**< Epoch bumps of the idempotent producer */
        int pid_cnt;      /**< PIDs that the idempotent producer acquired */

        /** How many times the brokers (ids 0 to 3) were added to the client,
         *  the throttle is kept by the broker. */
        int broker_added_cnt[4];

        /** The ProduceResponses that throttled the client */
        int produce_throttle_cnt;
        int produce_throttle_ms;     /**< the last throttle time */
        int produce_throttle_broker; /**< and the id of its broker */
        /** The InitProducerIdResponses that throttled the client */
        int init_pid_throttle_cnt;
        int init_pid_throttle_ms; /**< the last throttle time */
        /** The InitProducerIdRequests that timed out */
        int init_pid_tmout_cnt;
        int init_pid_tmout_ms;     /**< after how long, the last one */
        int init_pid_tmout_broker; /**< and the id of its broker */
} events;

/** Result of a produced message */
struct msgres {
        volatile int done;
        rd_kafka_resp_err_t err;
        int64_t offset;
        int64_t produced_ts; /**< When it was produced */
        int64_t dr_ts;       /**< When its delivery report was served */
};


static void events_reset(void) {
        mtx_lock(&events_lock);
        memset(&events, 0, sizeof(events));
        mtx_unlock(&events_lock);
}

/**
 * @returns the id of the broker in the name that precedes the message at
 *          \p msg in \p buf, "host:port/id: " or "TxnCoordinator/id: ".
 */
static int broker_id_before(const char *buf, const char *msg) {
        const char *slash = NULL, *q;

        for (q = buf; q < msg; q++)
                if (*q == '/')
                        slash = q;
        return slash ? atoi(slash + 1) : -1;
}

/**
 * @returns where \p buf reports the throttle time of a response, and its
 *          value in \p *msp, or NULL if it does not.
 *
 *          The broker thread logs that it applied the throttle time, or that
 *          it ignored it as it came from the previous host: which of the two
 *          happens to a response that is received just before the nodename of
 *          the broker changes depends on which thread is first.
 */
static const char *throttle_report(const char *buf, int *msp) {
        const char *applied = "Throttled for ";
        const char *ignored = "Ignoring the throttle time of ";
        const char *p;

        if ((p = strstr(buf, applied))) {
                *msp = atoi(p + strlen(applied));
                return p;
        }
        if ((p = strstr(buf, ignored))) {
                *msp = atoi(p + strlen(ignored));
                return p;
        }
        return NULL;
}

static void events_log_cb(const rd_kafka_t *rk,
                          int level,
                          const char *fac,
                          const char *buf) {
        const char *sent      = "Sent ProduceRequest (v";
        const char *throttled = "Throttled for ";
        const char *tmout     = "Timed out InitProducerIdRequest";
        const char *after     = "(after ";
        const char *p, *q;
        int ms;

        mtx_lock(&events_lock);
        if (!strcmp(fac, "REQTMOUT")) {
                events.reqtmout_cnt++;
                if ((p = strstr(buf, tmout))) {
                        q = strstr(p, after);

                        events.init_pid_tmout_cnt++;
                        events.init_pid_tmout_broker = broker_id_before(buf, p);
                        events.init_pid_tmout_ms =
                            q ? atoi(q + strlen(after)) : -1;
                }
        } else if (!strcmp(fac, "THROTTLE") &&
                   (p = throttle_report(buf, &ms)) &&
                   strstr(p, "by InitProducerIdResponse")) {
                events.init_pid_throttle_cnt++;
                events.init_pid_throttle_ms = ms;
        } else if (!strcmp(fac, "THROTTLE") && (p = strstr(buf, throttled)) &&
                   strstr(p, "by ProduceResponse")) {
                events.produce_throttle_cnt++;
                events.produce_throttle_broker = broker_id_before(buf, p);
                events.produce_throttle_ms     = atoi(p + strlen(throttled));
        } else if (!strcmp(fac, "BROKER") &&
                   (p = strstr(buf, "Added new broker with NodeId "))) {
                int id = atoi(p + strlen("Added new broker with NodeId "));

                if (id >= 0 && id < 4)
                        events.broker_added_cnt[id]++;
        } else if (!strcmp(fac, "DRAIN") && strstr(buf, "bumped epoch")) {
                events.bump_cnt++;
        } else if (!strcmp(fac, "GETPID") && strstr(buf, "Acquired PID{")) {
                events.pid_cnt++;
        } else if ((p = strstr(buf, sent)) && events.sent_cnt < EVENTS_MAX) {
                events.sent_broker[events.sent_cnt] = broker_id_before(buf, p);
                events.sent_ver[events.sent_cnt]    = atoi(p + strlen(sent));
                events.sent_ts[events.sent_cnt]     = test_clock();
                events.sent_cnt++;
        }
        mtx_unlock(&events_lock);
}

/**
 * @returns the number of ProduceRequests sent so far.
 */
static int events_sent_cnt(void) {
        int cnt;
        mtx_lock(&events_lock);
        cnt = events.sent_cnt;
        mtx_unlock(&events_lock);
        return cnt;
}

/**
 * @returns the time between the sending of ProduceRequests \p a and \p b.
 */
static int64_t events_sent_gap(int a, int b) {
        int64_t gap;
        mtx_lock(&events_lock);
        TEST_ASSERT(a < events.sent_cnt && b < events.sent_cnt,
                    "ProduceRequest %d or %d was not sent, %d were", a, b,
                    events.sent_cnt);
        gap = events.sent_ts[b] - events.sent_ts[a];
        mtx_unlock(&events_lock);
        return gap;
}

/**
 * @returns the time at which the \p nth (from 0) ProduceRequest was sent to
 *          \p broker.
 */
static int64_t events_sent_ts(int broker, int nth) {
        int64_t ts = -1;
        int i, n = 0;

        mtx_lock(&events_lock);
        for (i = 0; i < events.sent_cnt; i++) {
                if (events.sent_broker[i] == broker && n++ == nth) {
                        ts = events.sent_ts[i];
                        break;
                }
        }
        mtx_unlock(&events_lock);

        TEST_ASSERT(ts != -1, "ProduceRequest %d to broker %d was not sent",
                    nth, broker);
        return ts;
}

/**
 * @returns the time at which, and the version with which, the \p idx'th
 *          (from 0) ProduceRequest was sent, whatever the broker.
 */
static void events_sent_get(int idx, int64_t *tsp, int *verp) {
        mtx_lock(&events_lock);
        TEST_ASSERT(idx < events.sent_cnt,
                    "ProduceRequest %d was not sent, %d were", idx,
                    events.sent_cnt);
        *tsp  = events.sent_ts[idx];
        *verp = events.sent_ver[idx];
        mtx_unlock(&events_lock);
}

static int events_bump_cnt(void) {
        int cnt;
        mtx_lock(&events_lock);
        cnt = events.bump_cnt;
        mtx_unlock(&events_lock);
        return cnt;
}

static int events_reqtmout_cnt(void) {
        int cnt;
        mtx_lock(&events_lock);
        cnt = events.reqtmout_cnt;
        mtx_unlock(&events_lock);
        return cnt;
}


static void
dr_cb(rd_kafka_t *rk, const rd_kafka_message_t *rkmessage, void *o) {
        struct msgres *res = rkmessage->_private;

        res->err    = rkmessage->err;
        res->offset = rkmessage->offset;
        res->dr_ts  = test_clock();
        res->done   = 1;
}

/**
 * @brief Create a producer with the \p ... configuration, a NULL terminated
 *        list of property names and values.
 *
 * It logs the protocol requests and the throttling by the brokers, and
 * reports the delivery of the messages produced with produce1().
 * Destroy it with producer_destroy().
 */
static rd_kafka_t *producer_new(const char *bootstraps,
                                test_conf_log_interceptor_t **interceptorp,
                                ...) {
        const char *debug_contexts[] = {"protocol", "eos", "broker", NULL};
        rd_kafka_conf_t *conf;
        va_list ap;
        const char *name;

        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "linger.ms", "0");
        rd_kafka_conf_set_dr_msg_cb(conf, dr_cb);

        va_start(ap, interceptorp);
        while ((name = va_arg(ap, const char *)))
                test_conf_set(conf, name, va_arg(ap, const char *));
        va_end(ap);

        *interceptorp =
            test_conf_set_log_interceptor(conf, events_log_cb, debug_contexts);

        return test_create_handle(RD_KAFKA_PRODUCER, conf);
}

static void producer_destroy(rd_kafka_t *rk,
                             test_conf_log_interceptor_t *interceptor) {
        rd_kafka_destroy(rk);
        rd_free(interceptor);
}

/**
 * @brief Wait until the idempotent producer \p rk has a PID.
 *
 *        No message is sent before that, and an attempt to get one that fails,
 *        as when no broker is connected yet, is only retried 500ms later. Call
 *        it before producing with a short message.timeout.ms.
 */
static void wait_pid(rd_kafka_t *rk) {
        int64_t until = test_clock() + (int64_t)tmout_multip(30 * 1000) * 1000;
        int cnt;

        do {
                rd_kafka_poll(rk, 10);
                mtx_lock(&events_lock);
                cnt = events.pid_cnt;
                mtx_unlock(&events_lock);
        } while (!cnt && test_clock() < until);

        TEST_ASSERT(cnt > 0, "The idempotent producer did not acquire a PID");
}

/**
 * @brief Produce a message, its result is set in \p res.
 */
static void produce1(rd_kafka_t *rk,
                     const char *topic,
                     int32_t partition,
                     struct msgres *res) {
        rd_kafka_resp_err_t err;

        memset(res, 0, sizeof(*res));
        res->produced_ts = test_clock();
        err              = rd_kafka_producev(
            rk, RD_KAFKA_V_TOPIC(topic), RD_KAFKA_V_PARTITION(partition),
            RD_KAFKA_V_VALUE("msg", 3), RD_KAFKA_V_OPAQUE(res), RD_KAFKA_V_END);
        TEST_ASSERT(!err, "rd_kafka_producev() failed: %s",
                    rd_kafka_err2str(err));
}

/**
 * @brief Wait for the delivery report of \p res, up to \p timeout_ms scaled
 *        with tmout_multip(), as a message can be held back by a throttle
 *        that is scaled too.
 */
static void wait_dr(rd_kafka_t *rk, struct msgres *res, int timeout_ms) {
        const int scaled_ms = tmout_multip(timeout_ms);
        int64_t until       = test_clock() + (int64_t)scaled_ms * 1000;

        while (!res->done && test_clock() < until)
                rd_kafka_poll(rk, 50);

        TEST_ASSERT(res->done, "No delivery report within %dms", scaled_ms);
}

/**
 * @brief Produce a message and wait for it to be delivered.
 */
static void produce_ok(rd_kafka_t *rk,
                       const char *topic,
                       int32_t partition,
                       struct msgres *res) {
        produce1(rk, topic, partition, res);
        wait_dr(rk, res, 30 * 1000);
        TEST_ASSERT(!res->err, "Message not delivered: %s",
                    rd_kafka_err2str(res->err));
}

static void sleep_until(int64_t ts) {
        int64_t remains = ts - test_clock();
        if (remains > 0)
                rd_usleep(remains, NULL);
}

/**
 * @brief Assert that \p gap_us is at least \p min_ms, with a margin for
 *        the clocks.
 *
 * @param what The gap that is measured, as a noun phrase, such as
 *             "The gap between A and B". It is followed by "was Nms,
 *             expected at least Mms" when the assertion fails.
 */
#define ASSERT_GAP_AT_LEAST(gap_us, min_ms, what)                              \
        TEST_ASSERT((gap_us) + slack_us(min_ms) >= (int64_t)(min_ms) * 1000,   \
                    "%s was %" PRId64 "ms, expected at least %dms", what,      \
                    (int64_t)(gap_us) / 1000, (int)(min_ms))


/**
 *  @brief The next ProduceRequests are not sent until the throttle has passed,
 *        and the messages produced meanwhile are sent together.
 */
static void do_test_held_back(void) {
        const int throttle_ms = tmout_multip(2000);
        const char *topic     = test_mk_topic_name("0193_held_back", 1);
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        struct msgres first, batch[10];
        int i;

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));

        /* The response to the first ProduceRequest throttles the client */
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, 1, RD_KAFKAP_Produce, 1, throttle_ms));

        rk = producer_new(bootstraps, &interceptor, NULL);

        produce_ok(rk, topic, 0, &first);

        for (i = 0; i < 10; i++)
                produce1(rk, topic, 0, &batch[i]);
        for (i = 0; i < 10; i++) {
                wait_dr(rk, &batch[i], 30 * 1000);
                TEST_ASSERT(!batch[i].err, "Message %d not delivered: %s", i,
                            rd_kafka_err2str(batch[i].err));
        }

        TEST_ASSERT(events_sent_cnt() == 2,
                    "Expected the first message and then a batch with the "
                    "others, that is 2 ProduceRequests, got %d",
                    events_sent_cnt());
        ASSERT_GAP_AT_LEAST(
            events_sent_gap(0, 1), throttle_ms,
            "The gap between the first and the second ProduceRequest");

        producer_destroy(rk, interceptor);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The throttle time is taken from the response of any request type,
 *        as the broker mutes the whole connection.
 */
static void do_test_held_back_by_other_request(void) {
        const int throttle_ms = 3000;
        const char *topic     = test_mk_topic_name("0193_other_request", 1);
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        const struct rd_kafka_metadata *md;
        struct msgres warmup, res;
        int64_t ts, sent_ts;
        int sent_ver;

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));

        rk = producer_new(bootstraps, &interceptor, NULL);

        /* Connect, and let the client be idle. */
        produce_ok(rk, topic, 0, &warmup);

        /* The response to the next Metadata request throttles the client */
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, 1, RD_KAFKAP_Metadata, 1, throttle_ms));
        TEST_CALL_ERR__(rd_kafka_metadata(rk, 0, NULL, &md, 5000));
        rd_kafka_metadata_destroy(md);
        ts = test_clock();

        produce_ok(rk, topic, 0, &res);

        TEST_ASSERT(events_sent_cnt() == 2,
                    "Expected 2 ProduceRequests, got %d", events_sent_cnt());
        events_sent_get(1, &sent_ts, &sent_ver);
        ASSERT_GAP_AT_LEAST(
            sent_ts - ts, throttle_ms,
            "The gap between the throttled Metadata response and the "
            "ProduceRequest");

        producer_destroy(rk, interceptor);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief Only the throttled broker is not sent ProduceRequests.
 */
static void do_test_per_broker(void) {
        const int throttle_ms = tmout_multip(3000);
        const char *topic     = test_mk_topic_name("0193_per_broker", 1);
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        struct msgres warmup[2], throttled, held, other;

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(2, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 2, 1));
        TEST_CALL_ERR__(
            rd_kafka_mock_partition_set_leader(mcluster, topic, 0, 1));
        TEST_CALL_ERR__(
            rd_kafka_mock_partition_set_leader(mcluster, topic, 1, 2));

        rk = producer_new(bootstraps, &interceptor, NULL);

        /* Connect to both brokers */
        produce_ok(rk, topic, 0, &warmup[0]);
        produce_ok(rk, topic, 1, &warmup[1]);

        /* The first broker throttles the client */
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, 1, RD_KAFKAP_Produce, 1, throttle_ms));
        produce_ok(rk, topic, 0, &throttled);

        produce1(rk, topic, 0, &held);
        produce1(rk, topic, 1, &other);

        wait_dr(rk, &other, 30 * 1000);
        TEST_ASSERT(!other.err, "Message not delivered: %s",
                    rd_kafka_err2str(other.err));
        TEST_ASSERT(other.dr_ts - throttled.dr_ts <
                        (int64_t)tmout_multip(1000) * 1000,
                    "The message for the broker that is not throttled took "
                    "%" PRId64 "ms to be delivered",
                    (other.dr_ts - throttled.dr_ts) / 1000);

        wait_dr(rk, &held, 30 * 1000);
        TEST_ASSERT(!held.err, "Message not delivered: %s",
                    rd_kafka_err2str(held.err));

        /* The first broker was sent the ProduceRequests of the first message
         * to connect, of the one that was throttled, and of the one that was
         * held back. The second one those of the first message to connect,
         * and of the one that was not held back. */
        ASSERT_GAP_AT_LEAST(events_sent_ts(1, 2) - events_sent_ts(1, 1),
                            throttle_ms,
                            "The gap between the throttled and the held back "
                            "ProduceRequest");
        TEST_ASSERT(events_sent_ts(2, 1) - other.produced_ts <
                        (int64_t)tmout_multip(1000) * 1000,
                    "The ProduceRequest to the broker that is not throttled "
                    "was sent %" PRId64 "ms after the message was produced",
                    (events_sent_ts(2, 1) - other.produced_ts) / 1000);

        producer_destroy(rk, interceptor);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief A throttle time is only honored for the versions of the request
 *        that have the KIP-219 semantics.
 */
static void do_test_version_not_honored(void) {
        const int throttle_ms = tmout_multip(2000);
        const char *topic     = test_mk_topic_name("0193_version", 1);
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        struct msgres first, second;
        int64_t sent_ts;
        int sent_ver[2];

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));

        /* Produce v6 is the first version with KIP-219. */
        TEST_CALL_ERR__(
            rd_kafka_mock_set_apiversion(mcluster, RD_KAFKAP_Produce, 0, 5));
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, 1, RD_KAFKAP_Produce, 1, throttle_ms));

        rk = producer_new(bootstraps, &interceptor, NULL);

        produce_ok(rk, topic, 0, &first);
        /* The mock broker has muted the connection, it is delivered when that
         * is over. */
        produce_ok(rk, topic, 0, &second);

        TEST_ASSERT(events_sent_cnt() == 2,
                    "Expected 2 ProduceRequests, got %d", events_sent_cnt());
        events_sent_get(0, &sent_ts, &sent_ver[0]);
        events_sent_get(1, &sent_ts, &sent_ver[1]);
        TEST_ASSERT(sent_ver[0] == 5 && sent_ver[1] == 5,
                    "Expected Produce v5, got v%d and v%d", sent_ver[0],
                    sent_ver[1]);
        TEST_ASSERT(events_sent_gap(0, 1) < (int64_t)tmout_multip(500) * 1000,
                    "The second ProduceRequest was sent %" PRId64
                    "ms after the first, it must not be held back",
                    events_sent_gap(0, 1) / 1000);

        producer_destroy(rk, interceptor);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The messages that are held back still time out.
 */
static void do_test_held_back_message_timeout(void) {
        const int throttle_ms = tmout_multip(3000);
        const char *topic     = test_mk_topic_name("0193_msg_timeout", 1);
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        struct msgres first, held, after;

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, 1, RD_KAFKAP_Produce, 1, throttle_ms));

        rk = producer_new(bootstraps, &interceptor, "message.timeout.ms",
                          "1000", NULL);
        if (test_idempotent_producer) /* test-runner -P */
                wait_pid(rk);

        produce_ok(rk, topic, 0, &first);

        produce1(rk, topic, 0, &held);
        wait_dr(rk, &held, 30 * 1000);
        TEST_ASSERT(held.err == RD_KAFKA_RESP_ERR__MSG_TIMED_OUT,
                    "Expected the message to time out, got %s",
                    rd_kafka_err2str(held.err));
        TEST_ASSERT(held.dr_ts - held.produced_ts <
                        (int64_t)tmout_multip(2500) * 1000,
                    "The message timed out after %" PRId64
                    "ms, before the throttle ends",
                    (held.dr_ts - held.produced_ts) / 1000);
        TEST_ASSERT(events_sent_cnt() == 1,
                    "The message that timed out must not have been sent, "
                    "%d ProduceRequests were",
                    events_sent_cnt());

        /* The next one is sent when the throttle has passed. */
        sleep_until(first.dr_ts + (int64_t)throttle_ms * 1000 + 300 * 1000);
        produce_ok(rk, topic, 0, &after);
        TEST_ASSERT(events_sent_cnt() == 2,
                    "Expected 2 ProduceRequests, got %d", events_sent_cnt());

        producer_destroy(rk, interceptor);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The client can be destroyed while messages are held back. Like any
 *        message that is still queued, they are dropped: they are not sent and
 *        they don't get a delivery report.
 */
static void do_test_destroy_while_held_back(void) {
        const int throttle_ms = tmout_multip(10000);
        const char *topic     = test_mk_topic_name("0193_destroy", 1);
        struct msgres first, held;
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        int64_t ts;

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, 1, RD_KAFKAP_Produce, 1, throttle_ms));

        rk = producer_new(bootstraps, &interceptor, NULL);

        produce_ok(rk, topic, 0, &first);
        produce1(rk, topic, 0, &held);
        /* Let the broker thread see it, and hold it back. */
        rd_usleep(500 * 1000, NULL);

        ts = test_clock();
        rd_kafka_destroy(rk);
        TEST_ASSERT(test_clock() - ts < (int64_t)tmout_multip(3000) * 1000,
                    "rd_kafka_destroy() took %" PRId64
                    "ms with a throttle of %dms",
                    (test_clock() - ts) / 1000, throttle_ms);
        TEST_ASSERT(events_sent_cnt() == 1,
                    "Expected only the first message to be sent, that is 1 "
                    "ProduceRequest, got %d",
                    events_sent_cnt());
        TEST_ASSERT(!held.done,
                    "The held back message got a delivery report: %s",
                    rd_kafka_err2str(held.err));
        rd_free(interceptor);

        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


static rd_bool_t is_api_version_request_to(rd_kafka_mock_request_t *request,
                                           void *opaque) {
        return rd_kafka_mock_request_api_key(request) == RD_KAFKAP_ApiVersion &&
               rd_kafka_mock_request_id(request) == *(const int32_t *)opaque;
}

/**
 * @brief The connection attempts to a broker that is down fail, and are
 *        reported to the application when the connection is refused, as it
 *        is on Linux.
 */
static int ignore_connection_errors_cb(rd_kafka_t *rk,
                                       rd_kafka_resp_err_t err,
                                       const char *reason) {
        if (err == RD_KAFKA_RESP_ERR__TRANSPORT ||
            err == RD_KAFKA_RESP_ERR__ALL_BROKERS_DOWN) {
                TEST_SAY("Ignoring allowed error: %s: %s\n",
                         rd_kafka_err2name(err), reason);
                return 0;
        }
        return 1;
}


/**
 * @brief The connection to a broker that throttles the client is established
 *        again when it is closed while a message is held back for it, to be
 *        ready when the throttle ends. It is not when there is no message: the
 *        broker is only connected to when there is a need for it (sparse
 *        connections).
 *
 * Nothing else must request the connection, or it hides a failure:
 * - The client bootstraps from the other broker, that stays connected. If the
 *   only connection that goes down is the one to the bootstrap broker, the
 *   client connects to any broker to refresh the metadata.
 * - The brokers do not support telemetry: the requests that the client
 *   enqueues to a broker that is not connected connect to it. The client does
 *   not set enable.metrics.push=false instead, rd_kafka_destroy() of such a
 *   client fails the assertion of rd_kafka_telemetry_set_terminated() on the
 *   thread when asserts are enabled.
 *
 * The throttle is kept by the broker. The mock leaves a broker that is down
 * out of the metadata, and the client terminates the brokers that are not in
 * it: a broker that is added again continues the throttle, see
 * do_test_readded_broker(), but this test is about the connection of the broker
 * that stays. The client requests the metadata when the broker of a partition
 * is not up, at most once a second, so the broker is only down for as long as
 * it takes to close its connection.
 *
 * @param queued whether a message is held back when the connection is closed.
 */
static void do_test_reconnect_while_throttled(rd_bool_t queued) {
        const int throttle_ms = 4000;
        int32_t broker_id     = 1;
        const char *topic     = test_mk_topic_name("0193_reconnect", 1);
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        struct msgres first, held, after;
        int thr_cnt, thr_ms, thr_broker, added;
        int64_t window_end;
        size_t cnt;
        int attempt = 1;

        SUB_TEST_QUICK("%s", queued ? "message held back" : "no message");

retry:
        cnt = 0;
        events_reset();
        mcluster = test_mock_cluster_new(2, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));
        TEST_CALL_ERR__(
            rd_kafka_mock_partition_set_leader(mcluster, topic, 0, broker_id));
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, broker_id, RD_KAFKAP_Produce, 1, throttle_ms));
        TEST_CALL_ERR__(rd_kafka_mock_set_apiversion(
            mcluster, RD_KAFKAP_GetTelemetrySubscriptions, -1, -1));
        rd_kafka_mock_start_request_tracking(mcluster);

        /* Only the address of the second broker. */
        bootstraps = strchr(bootstraps, ',');
        TEST_ASSERT(bootstraps, "Expected the addresses of two brokers");
        bootstraps++;

        test_curr->is_fatal_cb = ignore_connection_errors_cb;
        rk                     = producer_new(bootstraps, &interceptor, NULL);

        /* The first broker connects, and throttles the client. */
        produce_ok(rk, topic, 0, &first);

        /* This message is held back. Let the broker thread see it. */
        if (queued)
                produce1(rk, topic, 0, &held);
        rd_usleep(300 * 1000, NULL);

        /* The client was throttled, and the message is held back, else the
         * test would pass whether the connection is requested or not. */
        mtx_lock(&events_lock);
        thr_cnt    = events.produce_throttle_cnt;
        thr_ms     = events.produce_throttle_ms;
        thr_broker = events.produce_throttle_broker;
        mtx_unlock(&events_lock);
        TEST_ASSERT(thr_cnt == 1 && thr_broker == broker_id &&
                        thr_ms == throttle_ms,
                    "Expected broker %" PRId32
                    " to throttle the client once for %dms in its "
                    "ProduceResponse, got %d throttle(s), the last by broker "
                    "%d for %dms",
                    broker_id, throttle_ms, thr_cnt, thr_broker, thr_ms);
        if (queued)
                TEST_ASSERT(!held.done && events_sent_cnt() == 1,
                            "Expected the message to be held back, it was "
                            "sent: %d ProduceRequests, delivery report %s",
                            events_sent_cnt(), held.done ? "received" : "none");

        /* Close the connection, the broker accepts connections again right
         * away. */
        rd_kafka_mock_clear_requests(mcluster);
        TEST_CALL_ERR__(rd_kafka_mock_broker_set_down(mcluster, broker_id));
        TEST_CALL_ERR__(rd_kafka_mock_broker_set_up(mcluster, broker_id));

        /* Look for a new connection until well before the throttle ends. */
        window_end = first.dr_ts + (int64_t)(throttle_ms - 1000) * 1000;
        while (test_clock() < window_end) {
                rd_kafka_poll(rk, 50);
                cnt = test_mock_get_matching_request_cnt(
                    mcluster, is_api_version_request_to, &broker_id);
                if (cnt > 0)
                        break;
        }

        if (queued) {
                TEST_ASSERT(cnt > 0,
                            "Expected the client to connect to broker %" PRId32
                            " again while it throttles the client and a "
                            "message is held back, it did not in the %" PRId64
                            "ms since the throttle of %dms started",
                            broker_id, (test_clock() - first.dr_ts) / 1000,
                            throttle_ms);

                /* The broker kept the throttle: it was not terminated and
                 * added again. */
                mtx_lock(&events_lock);
                added = events.broker_added_cnt[broker_id];
                mtx_unlock(&events_lock);

                if (added != 1 && attempt++ < 3) {
                        /* The client happened to request the metadata while the
                         * broker was down, so this is not the case to test. */
                        TEST_SAY("Broker %" PRId32
                                 " was added %d times, trying again\n",
                                 broker_id, added);
                        rd_kafka_destroy(rk);
                        rd_free(interceptor);
                        test_mock_cluster_destroy(mcluster);
                        goto retry;
                }

                TEST_ASSERT(added == 1,
                            "Expected broker %" PRId32
                            " to be added to the client once, it was %d "
                            "times: this test is about the connection of a "
                            "broker that stays, not of one that is added "
                            "again",
                            broker_id, added);

                /* The connection is back, the message is still held back
                 * until the throttle ends. */
                TEST_ASSERT(!held.done && events_sent_cnt() == 1,
                            "Expected the message to be held back when the "
                            "connection is back, it was sent: %d "
                            "ProduceRequests, delivery report %s",
                            events_sent_cnt(), held.done ? "received" : "none");
                wait_dr(rk, &held, 30 * 1000);
                TEST_ASSERT(!held.err, "Message not delivered: %s",
                            rd_kafka_err2str(held.err));
                TEST_ASSERT(events_sent_cnt() == 2,
                            "Expected 2 ProduceRequests, got %d",
                            events_sent_cnt());
                ASSERT_GAP_AT_LEAST(events_sent_gap(0, 1), throttle_ms,
                                    "The gap between the throttled and the "
                                    "held back ProduceRequest");
        } else {
                TEST_ASSERT(cnt == 0,
                            "Expected no connection to broker %" PRId32
                            " while nothing needs it, got %" PRIusz
                            " ApiVersionRequest(s) in the %" PRId64
                            "ms since the throttle of %dms started",
                            broker_id, cnt, (test_clock() - first.dr_ts) / 1000,
                            throttle_ms);

                /* The broker is connected to when a message needs it, when
                 * the throttle has passed. */
                sleep_until(first.dr_ts + (int64_t)throttle_ms * 1000 +
                            300 * 1000);
                produce_ok(rk, topic, 0, &after);
                TEST_ASSERT(events_sent_cnt() == 2,
                            "Expected 2 ProduceRequests, got %d",
                            events_sent_cnt());
        }

        producer_destroy(rk, interceptor);
        test_curr->is_fatal_cb = NULL;
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief A broker that is terminated and added again for the same endpoint
 *        continues the throttle of the one it replaces.
 *
 * A broker mutes the connection that it throttles, not the client: the new
 * connection to the broker is not muted until it throttles its first request,
 * and a ProduceRequest that the client sends to it is one that it had to hold
 * back. So the new broker holds back the ProduceRequests until the throttle of
 * the previous one ends.
 *
 * The mock leaves a broker that is down out of the metadata, and the client
 * terminates the brokers that are not in it. The metadata is requested while
 * the broker is down, and again when it is up at the same address.
 */
static void do_test_readded_broker(void) {
        const int throttle_ms = tmout_multip(5000);
        int32_t broker_id     = 1;
        const char *topic     = test_mk_topic_name("0193_readded", 1);
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        const struct rd_kafka_metadata *metadata;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        struct msgres first, held;
        int added;
        int64_t abs_timeout, first_sent_ts;

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(2, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));
        TEST_CALL_ERR__(
            rd_kafka_mock_partition_set_leader(mcluster, topic, 0, broker_id));
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, broker_id, RD_KAFKAP_Produce, 1, throttle_ms));

        /* Only the address of the second broker: the first is learned. */
        bootstraps = strchr(bootstraps, ',');
        TEST_ASSERT(bootstraps, "Expected the addresses of two brokers");
        bootstraps++;

        test_curr->is_fatal_cb = ignore_connection_errors_cb;
        rk                     = producer_new(bootstraps, &interceptor, NULL);

        /* The first broker connects, and throttles the client. */
        produce_ok(rk, topic, 0, &first);

        /* The client terminates it when the metadata doesn't have it... */
        TEST_CALL_ERR__(rd_kafka_mock_broker_set_down(mcluster, broker_id));
        TEST_CALL_ERR__(rd_kafka_metadata(rk, 1, NULL, &metadata, 5000));
        rd_kafka_metadata_destroy(metadata);

        /* ...and adds it again when it has it back, at the same address. */
        TEST_CALL_ERR__(rd_kafka_mock_broker_set_up(mcluster, broker_id));
        TEST_CALL_ERR__(rd_kafka_metadata(rk, 1, NULL, &metadata, 5000));
        rd_kafka_metadata_destroy(metadata);

        abs_timeout = test_clock() + 10 * 1000 * 1000;
        do {
                rd_kafka_poll(rk, 50);
                mtx_lock(&events_lock);
                added = events.broker_added_cnt[broker_id];
                mtx_unlock(&events_lock);
        } while (added < 2 && test_clock() < abs_timeout);
        TEST_ASSERT(added >= 2,
                    "Expected broker %" PRId32
                    " to be terminated and added again, it was added %d "
                    "time(s)",
                    broker_id, added);

        /* The throttle has not ended, or the test proves nothing. It is
         * counted from when the first request was sent, before it started. */
        first_sent_ts = events_sent_ts(broker_id, 0);
        TEST_ASSERT(test_clock() + (int64_t)tmout_multip(2000) * 1000 <
                        first_sent_ts + (int64_t)throttle_ms * 1000,
                    "The throttle of %dms had almost ended %" PRId64
                    "ms after the first ProduceRequest was sent, the test is "
                    "too slow",
                    throttle_ms, (test_clock() - first_sent_ts) / 1000);

        /* The message is held back by the new broker until it ends. */
        produce1(rk, topic, 0, &held);
        wait_dr(rk, &held, 30 * 1000);
        TEST_ASSERT(!held.err, "Message not delivered: %s",
                    rd_kafka_err2str(held.err));
        TEST_ASSERT(events_sent_cnt() == 2,
                    "Expected 2 ProduceRequests, got %d", events_sent_cnt());
        ASSERT_GAP_AT_LEAST(events_sent_gap(0, 1), throttle_ms,
                            "The gap between the throttled ProduceRequest and "
                            "the one sent by the broker that was added again");

        producer_destroy(rk, interceptor);
        test_curr->is_fatal_cb = NULL;
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The requests that the broker has not read yet when it throttles the
 *        connection do not time out while it is muted.
 *
 * rd_kafka_query_watermark_offsets() sends two ListOffsetsRequests, one
 * right after the other, and nothing else sends them.
 */
static void do_test_pipelined_requests_timeout(void) {
        const int throttle_ms = 4000;
        const char *topic     = test_mk_topic_name("0193_pipelined", 1);
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        int64_t low, high, ts;
        rd_kafka_resp_err_t err;

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));

        /* The response to the first ListOffsetsRequest throttles the client,
         * the second one is not read by the broker until it has passed, which
         * is much longer than socket.timeout.ms. */
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, 1, RD_KAFKAP_ListOffsets, 1, throttle_ms));

        rk = producer_new(bootstraps, &interceptor, "socket.timeout.ms", "1000",
                          NULL);

        ts  = test_clock();
        err = rd_kafka_query_watermark_offsets(rk, topic, 0, &low, &high,
                                               30 * 1000);
        TEST_SAY("Query took %" PRId64 "ms: %s\n", (test_clock() - ts) / 1000,
                 rd_kafka_err2str(err));
        TEST_ASSERT(!err, "Query failed: %s", rd_kafka_err2str(err));
        ASSERT_GAP_AT_LEAST(test_clock() - ts, throttle_ms,
                            "The duration of the query");
        TEST_ASSERT(events_reqtmout_cnt() == 0, "%d request(s) timed out",
                    events_reqtmout_cnt());

        producer_destroy(rk, interceptor);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief A request that is sent to a connection that is muted by the broker
 *        does not time out.
 *
 * Metadata requests are not held back by the client, only Produce and
 * Fetch are.
 */
static void do_test_request_sent_while_muted(void) {
        const int throttle_ms = 4000;
        const char *topic     = test_mk_topic_name("0193_muted", 1);
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        const struct rd_kafka_metadata *md;
        struct msgres warmup;
        rd_kafka_resp_err_t err;
        int64_t ts;

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));

        rk = producer_new(bootstraps, &interceptor, "socket.timeout.ms", "1000",
                          NULL);

        /* Connect, and let the client be idle. */
        produce_ok(rk, topic, 0, &warmup);

        /* The response to the next Metadata request throttles the client */
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, 1, RD_KAFKAP_Metadata, 1, throttle_ms));
        TEST_CALL_ERR__(rd_kafka_metadata(rk, 0, NULL, &md, 5000));
        rd_kafka_metadata_destroy(md);

        /* This one is not read by the broker until the throttle has passed,
         * which is much longer than socket.timeout.ms. */
        ts  = test_clock();
        err = rd_kafka_metadata(rk, 0, NULL, &md, 30 * 1000);
        TEST_SAY("Metadata request took %" PRId64 "ms: %s\n",
                 (test_clock() - ts) / 1000, rd_kafka_err2str(err));
        TEST_ASSERT(!err, "Metadata request failed: %s", rd_kafka_err2str(err));
        rd_kafka_metadata_destroy(md);
        ASSERT_GAP_AT_LEAST(test_clock() - ts, throttle_ms - 500,
                            "The duration of the Metadata request");
        TEST_ASSERT(events_reqtmout_cnt() == 0, "%d request(s) timed out",
                    events_reqtmout_cnt());

        producer_destroy(rk, interceptor);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief A response with an error and a throttle time: the messages are
 *        retried when the throttle has passed, and delivered once and in order.
 */
static void do_test_idempotent_retry_held_back(void) {
        const int throttle_ms = tmout_multip(2000);
        const char *topic     = test_mk_topic_name("0193_retry", 1);
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        struct msgres first, second;

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));

        rd_kafka_mock_push_request_errors(
            mcluster, RD_KAFKAP_Produce, 1,
            RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS);
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, 1, RD_KAFKAP_Produce, 1, throttle_ms));

        rk = producer_new(bootstraps, &interceptor, "enable.idempotence",
                          "true", NULL);

        produce_ok(rk, topic, 0, &first);
        produce_ok(rk, topic, 0, &second);

        TEST_ASSERT(first.offset == 0 && second.offset == 1,
                    "Expected the messages at offsets 0 and 1, got %" PRId64
                    " and %" PRId64,
                    first.offset, second.offset);
        TEST_ASSERT(events_sent_cnt() == 3,
                    "Expected the failed ProduceRequest, its retry and the "
                    "one of the second message, got %d",
                    events_sent_cnt());
        ASSERT_GAP_AT_LEAST(
            events_sent_gap(0, 1), throttle_ms,
            "The gap between the failed ProduceRequest and its retry");

        producer_destroy(rk, interceptor);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The idempotent producer bumps its epoch when a message times out,
 *        also if it was held back, and carries on when the throttle has
 *        passed.
 */
static void do_test_idempotent_held_back_timeout(void) {
        const int throttle_ms = 3000;
        const char *topic     = test_mk_topic_name("0193_idemp_timeout", 1);
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        struct msgres first, held, after;
        char errstr[256];

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, 1, RD_KAFKAP_Produce, 1, throttle_ms));

        rk = producer_new(bootstraps, &interceptor, "enable.idempotence",
                          "true", "message.timeout.ms", "1000", NULL);
        wait_pid(rk);

        produce_ok(rk, topic, 0, &first);

        produce1(rk, topic, 0, &held);
        wait_dr(rk, &held, 30 * 1000);
        TEST_ASSERT(held.err == RD_KAFKA_RESP_ERR__MSG_TIMED_OUT,
                    "Expected the message to time out, got %s",
                    rd_kafka_err2str(held.err));
        TEST_ASSERT(events_sent_cnt() == 1,
                    "The message that timed out must not have been sent, "
                    "%d ProduceRequests were",
                    events_sent_cnt());

        /* The next one is sent when the throttle has passed. */
        sleep_until(first.dr_ts + (int64_t)throttle_ms * 1000 + 300 * 1000);
        produce_ok(rk, topic, 0, &after);

        TEST_ASSERT(events_bump_cnt() == 1,
                    "Expected 1 epoch bump after the message timeout, got %d",
                    events_bump_cnt());
        TEST_ASSERT(!rd_kafka_fatal_error(rk, errstr, sizeof(errstr)),
                    "Fatal error: %s", errstr);

        producer_destroy(rk, interceptor);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief The transactional producer with its messages held back by the
 *        throttle: commit_transaction() times out and can be called again.
 */
static void do_test_txn_commit_timeout(void) {
        const int throttle_ms = 3000;
        const char *topic     = test_mk_topic_name("0193_txn_commit", 1);
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        struct msgres first, held;
        rd_kafka_error_t *error;

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));

        rk = producer_new(bootstraps, &interceptor, "transactional.id",
                          "0193_txn_commit", NULL);
        TEST_CALL_ERROR__(rd_kafka_init_transactions(rk, 30 * 1000));
        TEST_CALL_ERROR__(rd_kafka_begin_transaction(rk));

        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, 1, RD_KAFKAP_Produce, 1, throttle_ms));
        produce_ok(rk, topic, 0, &first);
        produce1(rk, topic, 0, &held);

        error = rd_kafka_commit_transaction(rk, 1000);
        TEST_ASSERT(error, "Expected commit_transaction() to time out");
        TEST_ASSERT(rd_kafka_error_code(error) == RD_KAFKA_RESP_ERR__TIMED_OUT,
                    "Expected a timeout, got %s", rd_kafka_error_string(error));
        TEST_ASSERT(rd_kafka_error_is_retriable(error),
                    "Expected a retriable error: %s",
                    rd_kafka_error_string(error));
        rd_kafka_error_destroy(error);
        TEST_ASSERT(events_sent_cnt() == 1,
                    "The message held back must not have been sent, "
                    "%d ProduceRequests were",
                    events_sent_cnt());

        TEST_CALL_ERROR__(rd_kafka_commit_transaction(rk, 30 * 1000));
        wait_dr(rk, &held, 1000);
        TEST_ASSERT(!held.err, "Message not delivered: %s",
                    rd_kafka_err2str(held.err));
        ASSERT_GAP_AT_LEAST(
            held.dr_ts - first.dr_ts, throttle_ms,
            "The gap between the delivery of the first and the held "
            "back message");

        producer_destroy(rk, interceptor);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


static rd_bool_t is_init_producer_id_request(rd_kafka_mock_request_t *request,
                                             void *opaque) {
        return rd_kafka_mock_request_api_key(request) ==
               RD_KAFKAP_InitProducerId;
}


/**
 * @brief A message of a transaction that times out while it is held back
 *        makes the transaction abortable. After the abort the epoch is bumped
 *        and the next transaction works.
 */
static void do_test_txn_held_back_timeout(void) {
        const int throttle_ms = 3000;
        const char *topic     = test_mk_topic_name("0193_txn_timeout", 1);
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        struct msgres first, held, next;
        rd_kafka_error_t *error;
        size_t init_pid_cnt;
        char errstr[256];

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));
        rd_kafka_mock_start_request_tracking(mcluster);

        rk = producer_new(bootstraps, &interceptor, "transactional.id",
                          "0193_txn_timeout", "message.timeout.ms", "1000",
                          "socket.timeout.ms", "1000", NULL);
        TEST_CALL_ERROR__(rd_kafka_init_transactions(rk, 30 * 1000));
        TEST_CALL_ERROR__(rd_kafka_begin_transaction(rk));

        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, 1, RD_KAFKAP_Produce, 1, throttle_ms));
        produce_ok(rk, topic, 0, &first);

        produce1(rk, topic, 0, &held);
        wait_dr(rk, &held, 30 * 1000);
        TEST_ASSERT(held.err == RD_KAFKA_RESP_ERR__MSG_TIMED_OUT,
                    "Expected the message to time out, got %s",
                    rd_kafka_err2str(held.err));

        error = rd_kafka_commit_transaction(rk, 30 * 1000);
        TEST_ASSERT(error, "Expected commit_transaction() to fail");
        TEST_ASSERT(rd_kafka_error_txn_requires_abort(error),
                    "Expected an abortable error, got %s",
                    rd_kafka_error_string(error));
        rd_kafka_error_destroy(error);

        TEST_CALL_ERROR__(rd_kafka_abort_transaction(rk, 30 * 1000));

        /* The next message is held back until the throttle has passed, which
         * is later than its message.timeout.ms. */
        sleep_until(first.dr_ts + (int64_t)throttle_ms * 1000 + 500 * 1000);
        TEST_CALL_ERROR__(rd_kafka_begin_transaction(rk));
        produce_ok(rk, topic, 0, &next);
        TEST_CALL_ERROR__(rd_kafka_commit_transaction(rk, 30 * 1000));

        TEST_ASSERT(!rd_kafka_fatal_error(rk, errstr, sizeof(errstr)),
                    "Fatal error: %s", errstr);
        TEST_ASSERT(events_reqtmout_cnt() == 0, "%d request(s) timed out",
                    events_reqtmout_cnt());

        init_pid_cnt = test_mock_get_matching_request_cnt(
            mcluster, is_init_producer_id_request, NULL);
        rd_kafka_mock_stop_request_tracking(mcluster);
        TEST_ASSERT(init_pid_cnt == 2,
                    "Expected an InitProducerId for the first PID and one "
                    "for the epoch bump, got %" PRIusz,
                    init_pid_cnt);

        producer_destroy(rk, interceptor);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief Aborting a transaction purges its messages that are held back,
 *        it does not wait for the throttle.
 *
 * The transaction coordinator has its own connection to the broker, the
 * throttle of the connection that is used to produce does not mute it.
 */
static void do_test_txn_abort_held_back(void) {
        const int throttle_ms = 3000;
        const char *topic     = test_mk_topic_name("0193_txn_abort", 1);
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        struct msgres first, held[2], next;
        int64_t ts;
        int i;

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));

        rk = producer_new(bootstraps, &interceptor, "transactional.id",
                          "0193_txn_abort", "socket.timeout.ms", "1000", NULL);
        TEST_CALL_ERROR__(rd_kafka_init_transactions(rk, 30 * 1000));
        TEST_CALL_ERROR__(rd_kafka_begin_transaction(rk));

        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, 1, RD_KAFKAP_Produce, 1, throttle_ms));
        produce_ok(rk, topic, 0, &first);
        produce1(rk, topic, 0, &held[0]);
        produce1(rk, topic, 0, &held[1]);

        ts = test_clock();
        TEST_CALL_ERROR__(rd_kafka_abort_transaction(rk, 30 * 1000));
        TEST_SAY("Abort took %" PRId64 "ms\n", (test_clock() - ts) / 1000);
        TEST_ASSERT(test_clock() - ts < (int64_t)throttle_ms * 1000 / 2,
                    "The abort took %" PRId64 "ms, with a throttle of %dms",
                    (test_clock() - ts) / 1000, throttle_ms);

        for (i = 0; i < 2; i++) {
                wait_dr(rk, &held[i], 5000);
                TEST_ASSERT(held[i].err == RD_KAFKA_RESP_ERR__PURGE_QUEUE,
                            "Expected the held back message to be purged, "
                            "got %s",
                            rd_kafka_err2str(held[i].err));
        }
        TEST_ASSERT(events_sent_cnt() == 1,
                    "The messages held back must not have been sent, "
                    "%d ProduceRequests were",
                    events_sent_cnt());

        TEST_CALL_ERROR__(rd_kafka_begin_transaction(rk));
        produce_ok(rk, topic, 0, &next);
        TEST_CALL_ERROR__(rd_kafka_commit_transaction(rk, 30 * 1000));
        TEST_ASSERT(events_reqtmout_cnt() == 0, "%d request(s) timed out",
                    events_reqtmout_cnt());

        producer_destroy(rk, interceptor);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


static rd_bool_t
is_init_producer_id_request_to(rd_kafka_mock_request_t *request, void *opaque) {
        return rd_kafka_mock_request_api_key(request) ==
                   RD_KAFKAP_InitProducerId &&
               rd_kafka_mock_request_id(request) == *(const int32_t *)opaque;
}


/**
 * @brief The throttle of a transaction coordinator does not apply to the
 *        next one.
 *
 * The coordinator throttles the producer and says it is not the coordinator
 * any more. The transaction coordinator is a logical broker, its address is
 * changed to the one of the new coordinator. That one has not throttled the
 * producer: the timeouts of the requests sent to it must not be extended, so a
 * request that it answers too late times out as usual.
 */
static void do_test_txn_coord_change(void) {
        const int throttle_ms       = 60 * 1000;
        const int socket_timeout_ms = 1000; /* socket.timeout.ms below */
        const int new_coord_rtt_ms  = 3000;
        const char *txnid           = "0193_txn_coord_change";
        int32_t coord_id;
        size_t cnt;
        int thr_cnt, thr_ms;
        int tmo_cnt, tmo_ms, tmo_broker;
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        test_conf_log_interceptor_t *interceptor;
        rd_kafka_t *rk;
        rd_kafka_error_t *error;

        SUB_TEST_QUICK();

        events_reset();
        mcluster = test_mock_cluster_new(2, &bootstraps);
        rd_kafka_mock_start_request_tracking(mcluster);
        rd_kafka_mock_coordinator_set(mcluster, "transaction", txnid, 1);

        /* The first coordinator answers that it is not the coordinator, and
         * throttles the producer. */
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 1, RD_KAFKAP_InitProducerId, 1,
            RD_KAFKA_RESP_ERR_NOT_COORDINATOR, 0));
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_throttle(
            mcluster, 1, RD_KAFKAP_InitProducerId, 1, throttle_ms));

        /* The new coordinator answers after the request timeout. */
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 2, RD_KAFKAP_InitProducerId, 1,
            RD_KAFKA_RESP_ERR_NO_ERROR, new_coord_rtt_ms));

        rk = producer_new(bootstraps, &interceptor, "transactional.id", txnid,
                          "socket.timeout.ms", "1000", NULL);

        /* Start to acquire the PID. The call times out or fails with the
         * error of the first coordinator, the producer queries for the
         * transaction coordinator again after it has lost it: change it
         * before. */
        error = rd_kafka_init_transactions(rk, 100);
        TEST_ASSERT(error, "Expected init_transactions() to fail");
        TEST_ASSERT(rd_kafka_error_is_retriable(error),
                    "Expected a retriable error: %s",
                    rd_kafka_error_string(error));
        rd_kafka_error_destroy(error);

        coord_id = 1;
        while (!test_mock_get_matching_request_cnt(
            mcluster, is_init_producer_id_request_to, &coord_id))
                rd_usleep(10 * 1000, 0);
        rd_kafka_mock_coordinator_set(mcluster, "transaction", txnid, 2);

        TEST_CALL_ERROR__(rd_kafka_init_transactions(rk, 30 * 1000));

        mtx_lock(&events_lock);
        thr_cnt    = events.init_pid_throttle_cnt;
        thr_ms     = events.init_pid_throttle_ms;
        tmo_cnt    = events.init_pid_tmout_cnt;
        tmo_ms     = events.init_pid_tmout_ms;
        tmo_broker = events.init_pid_tmout_broker;
        mtx_unlock(&events_lock);

        /* The first coordinator did throttle the producer, else the test
         * would pass whether the throttle is dropped or not. The throttle
         * time of its response was applied and then reset when the
         * coordinator changed, or ignored as it is from the previous
         * coordinator, whichever happened first. Only the first coordinator
         * throttles, the broker is not told from the name of the
         * transaction coordinator in the log: it has changed by then. */
        TEST_ASSERT(thr_cnt == 1 && thr_ms == throttle_ms,
                    "Expected the first coordinator to throttle the producer "
                    "once for %dms in its InitProducerIdResponse, got %d "
                    "throttle(s), the last for %dms",
                    throttle_ms, thr_cnt, thr_ms);

        /* The new coordinator answers after the request timeout: the
         * request times out, the throttle of the previous coordinator
         * must not extend its timeout. */
        TEST_ASSERT(tmo_cnt == 1 && tmo_broker == 2,
                    "Expected the first InitProducerId sent to the new "
                    "coordinator (broker 2), and only it, to time out, "
                    "got %d timeout(s), the last on broker %d",
                    tmo_cnt, tmo_broker);
        /* The timeouts are scanned for once a second. */
        TEST_ASSERT(tmo_ms >= socket_timeout_ms &&
                        tmo_ms < socket_timeout_ms + 1500,
                    "Expected the InitProducerId to time out after "
                    "socket.timeout.ms=%dms, it did after %dms, while "
                    "the new coordinator answers after %dms",
                    socket_timeout_ms, tmo_ms, new_coord_rtt_ms);

        coord_id = 1;
        cnt      = test_mock_get_matching_request_cnt(
            mcluster, is_init_producer_id_request_to, &coord_id);
        TEST_ASSERT(cnt == 1,
                    "Expected 1 InitProducerId to the first coordinator, "
                    "got %" PRIusz,
                    cnt);
        coord_id = 2;
        cnt      = test_mock_get_matching_request_cnt(
            mcluster, is_init_producer_id_request_to, &coord_id);
        TEST_ASSERT(cnt == 2,
                    "Expected 2 InitProducerIds to the new coordinator, the "
                    "first timed out and the second was answered, got "
                    "%" PRIusz,
                    cnt);
        rd_kafka_mock_stop_request_tracking(mcluster);

        producer_destroy(rk, interceptor);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


int main_0193_produce_throttle_mock(int argc, char **argv) {
        if (test_needs_auth()) {
                TEST_SKIP("Mock cluster does not support SSL/SASL\n");
                return 0;
        }

        mtx_init(&events_lock, mtx_plain);

        do_test_held_back();
        do_test_held_back_by_other_request();
        do_test_per_broker();
        do_test_version_not_honored();
        do_test_held_back_message_timeout();
        do_test_destroy_while_held_back();
        do_test_reconnect_while_throttled(rd_true);
        do_test_reconnect_while_throttled(rd_false);
        do_test_readded_broker();
        do_test_pipelined_requests_timeout();
        do_test_request_sent_while_muted();
        do_test_idempotent_retry_held_back();
        do_test_idempotent_held_back_timeout();
        do_test_txn_commit_timeout();
        do_test_txn_held_back_timeout();
        do_test_txn_abort_held_back();
        do_test_txn_coord_change();

        mtx_destroy(&events_lock);

        return 0;
}
