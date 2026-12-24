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
 * @name A topic that was deleted on the broker and is not used anymore is
 *       freed by the client.
 *
 * rd_kafka_topic_new0() creates a UA partition for every topic, and the UA
 * partition holds a reference to its topic, so a topic object was only freed
 * when the rd_kafka_t was destroyed. A consumer that subscribed to topics
 * that were deleted afterwards kept one topic object per deleted topic.
 *
 * The test counts the topics that the client lists in its statistics, as
 * the statistics have one entry per topic object that the client holds.
 */

#define TOPIC_CNT 20

/** The client has to notice the deletions and scan its topics (every second).
 */
#define FREE_TIMEOUT_S 30


static mtx_t stats_lock;
static char *last_stats;    /**< Latest statistics JSON */
static char topic_base[64]; /**< Common prefix of the topics */

static int stats_cb(rd_kafka_t *rk, char *json, size_t json_len, void *opaque) {
        mtx_lock(&stats_lock);
        if (last_stats)
                free(last_stats);
        last_stats = strdup(json);
        mtx_unlock(&stats_lock);
        return 0; /* librdkafka frees json */
}


/** @returns the number of topic objects of the test topics that \p rk
 *           holds, from the latest statistics, or -1 if there are none yet. */
static int topic_obj_cnt(void) {
        char needle[128];
        const char *p;
        int cnt = 0;

        rd_snprintf(needle, sizeof(needle), "\"metadata_age\":");

        mtx_lock(&stats_lock);
        if (!last_stats) {
                mtx_unlock(&stats_lock);
                return -1;
        }
        for (p = last_stats; (p = strstr(p, needle)); p += strlen(needle))
                cnt++;
        mtx_unlock(&stats_lock);

        return cnt;
}


static void reset_stats(void) {
        mtx_lock(&stats_lock);
        free(last_stats);
        last_stats = NULL;
        mtx_unlock(&stats_lock);
}


/**
 * @brief Poll \p rk until it holds no topic objects.
 */
static void wait_topics_freed(rd_kafka_t *rk) {
        int64_t timeout = test_clock() + FREE_TIMEOUT_S * 1000 * 1000;
        int cnt;

        while ((cnt = topic_obj_cnt()) != 0 && test_clock() < timeout) {
                if (rd_kafka_type(rk) == RD_KAFKA_CONSUMER) {
                        rd_kafka_message_t *rkm =
                            rd_kafka_consumer_poll(rk, 100);
                        if (rkm)
                                rd_kafka_message_destroy(rkm);
                } else
                        rd_kafka_poll(rk, 100);
        }

        TEST_SAY("Topic objects with the topics deleted: %d\n", cnt);
        TEST_ASSERT(cnt == 0,
                    "%d topic objects of the deleted topics are not freed",
                    cnt);
}


/**
 * @brief Poll \p c until it is assigned \p partition_cnt partitions.
 */
static void wait_assignment(rd_kafka_t *c, int partition_cnt) {
        int64_t timeout = test_clock() + 30 * 1000 * 1000;

        while (test_clock() < timeout) {
                rd_kafka_topic_partition_list_t *assignment;
                int cnt;

                rd_kafka_message_t *rkm = rd_kafka_consumer_poll(c, 100);
                if (rkm)
                        rd_kafka_message_destroy(rkm);

                TEST_CALL_ERR__(rd_kafka_assignment(c, &assignment));
                cnt = assignment->cnt;
                rd_kafka_topic_partition_list_destroy(assignment);
                if (cnt == partition_cnt)
                        return;
        }

        TEST_FAIL("Timed out waiting for %d assigned partitions",
                  partition_cnt);
}


/**
 * @brief Topics of a consumer's subscription are freed when they are deleted,
 *        and can be consumed if they are created again.
 */
static void do_test_consumer(void) {
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        rd_kafka_conf_t *conf;
        rd_kafka_t *c;
        rd_kafka_topic_partition_list_t *subs;
        char topics[TOPIC_CNT][96];
        int i, cnt;
        int64_t timeout;

        SUB_TEST();

        reset_stats();
        rd_snprintf(topic_base, sizeof(topic_base), "%s",
                    test_mk_topic_name("0199", 1));

        mcluster = test_mock_cluster_new(1, &bootstraps);

        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "topic.metadata.refresh.interval.ms", "500");
        test_conf_set(conf, "topic.metadata.propagation.max.ms", "1000");
        test_conf_set(conf, "auto.offset.reset", "earliest");
        test_conf_set(conf, "statistics.interval.ms", "200");
        rd_kafka_conf_set_stats_cb(conf, stats_cb);

        c = test_create_consumer(test_str_id_generate_tmp(), NULL, conf, NULL);

        subs = rd_kafka_topic_partition_list_new(TOPIC_CNT);
        for (i = 0; i < TOPIC_CNT; i++) {
                rd_snprintf(topics[i], sizeof(topics[i]), "%s_%d", topic_base,
                            i);
                TEST_CALL_ERR__(
                    rd_kafka_mock_topic_create(mcluster, topics[i], 1, 1));
                rd_kafka_topic_partition_list_add(subs, topics[i],
                                                  RD_KAFKA_PARTITION_UA);
        }

        TEST_SAY("Subscribing to %d topics\n", TOPIC_CNT);
        TEST_CALL_ERR__(rd_kafka_subscribe(c, subs));
        rd_kafka_topic_partition_list_destroy(subs);

        wait_assignment(c, TOPIC_CNT);

        /* Wait for statistics that list the topics. */
        timeout = test_clock() + 10 * 1000 * 1000;
        while ((cnt = topic_obj_cnt()) < TOPIC_CNT && test_clock() < timeout) {
                rd_kafka_message_t *rkm = rd_kafka_consumer_poll(c, 100);
                if (rkm)
                        rd_kafka_message_destroy(rkm);
        }
        TEST_SAY("Topic objects with the topics existing: %d\n", cnt);
        TEST_ASSERT(cnt >= TOPIC_CNT,
                    "Expected at least %d topic objects, not %d", TOPIC_CNT,
                    cnt);

        TEST_SAY("Deleting the topics\n");
        for (i = 0; i < TOPIC_CNT; i++)
                TEST_CALL_ERR__(
                    rd_kafka_mock_topic_delete(mcluster, topics[i]));

        /* All the topic objects are freed, none is kept until the client is
         * destroyed. */
        wait_topics_freed(c);

        TEST_SAY("Creating one of the topics again\n");
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topics[0], 1, 1));
        test_produce_msgs_easy_v(topics[0], 0, 0, 0, 10, 0, "bootstrap.servers",
                                 bootstraps, NULL);
        test_consumer_poll("recreated", c, 0, -1, 0, 10, NULL);

        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


/**
 * @brief Topics that a producer only refers to by name are freed when they
 *        are deleted, and can be produced to if they are created again.
 */
static void do_test_producer(void) {
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        const char *topic = test_mk_topic_name("0199_producer", 1);
        rd_kafka_conf_t *conf;
        rd_kafka_t *p;
        int i, remains = 0;

        SUB_TEST();

        reset_stats();
        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));

        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "topic.metadata.refresh.interval.ms", "500");
        test_conf_set(conf, "topic.metadata.propagation.max.ms", "1000");
        test_conf_set(conf, "statistics.interval.ms", "200");
        rd_kafka_conf_set_stats_cb(conf, stats_cb);
        rd_kafka_conf_set_dr_msg_cb(conf, test_dr_msg_cb);
        p = test_create_handle(RD_KAFKA_PRODUCER, conf);

        for (i = 0; i < 2; i++) {
                remains = 1;
                TEST_CALL_ERR__(rd_kafka_producev(
                    p, RD_KAFKA_V_TOPIC(topic), RD_KAFKA_V_VALUE("hi", 2),
                    RD_KAFKA_V_OPAQUE(&remains), RD_KAFKA_V_END));
                TEST_CALL_ERR__(rd_kafka_flush(p, tmout_multip(10000)));
                TEST_ASSERT(remains == 0, "Message was not delivered");

                if (i == 0) {
                        /* The producer's metadata requests would make the
                         * mock cluster create a deleted topic again. */
                        rd_kafka_mock_topic_set_error(
                            mcluster, topic,
                            RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART);
                        reset_stats();
                        wait_topics_freed(p);
                        rd_kafka_mock_topic_set_error(
                            mcluster, topic, RD_KAFKA_RESP_ERR_NO_ERROR);
                }
        }

        rd_kafka_destroy(p);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


#define CONCURRENT_TOPIC_CNT  300
#define CONCURRENT_THREAD_CNT 3

struct concurrent_args {
        rd_kafka_t *rk;
        int64_t until;
        int seed;
};

static int topic_new_thread(void *arg) {
        struct concurrent_args *args = arg;
        int i                        = args->seed;

        while (test_clock() < args->until) {
                char topic[64];
                rd_kafka_topic_t *rkt;

                i = (i + 7) % CONCURRENT_TOPIC_CNT;
                rd_snprintf(topic, sizeof(topic), "deleted_%d", i);

                rkt = rd_kafka_topic_new(args->rk, topic, NULL);
                TEST_ASSERT(rkt, "topic_new() failed");
                TEST_ASSERT(!strcmp(rd_kafka_topic_name(rkt), topic),
                            "Expected topic %s, not %s", topic,
                            rd_kafka_topic_name(rkt));
                rd_kafka_topic_destroy(rkt);
        }

        return 0;
}


/**
 * @brief Look up topics from application threads while the main thread frees
 *        them. If a topic that is being freed is used again, an assertion
 *        in rd_kafka_topic_destroy_final() fails.
 */
static void do_test_concurrent(void) {
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        rd_kafka_conf_t *conf;
        rd_kafka_t *c;
        thrd_t thrds[CONCURRENT_THREAD_CNT];
        struct concurrent_args args[CONCURRENT_THREAD_CNT];
        int i;

        SUB_TEST();

        reset_stats();
        mcluster = test_mock_cluster_new(1, &bootstraps);
        for (i = 0; i < CONCURRENT_TOPIC_CNT; i++) {
                char topic[64];
                rd_snprintf(topic, sizeof(topic), "deleted_%d", i);
                rd_kafka_mock_topic_set_error(
                    mcluster, topic, RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART);
        }

        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "topic.metadata.refresh.interval.ms", "500");
        test_conf_set(conf, "topic.metadata.propagation.max.ms", "0");
        test_conf_set(conf, "statistics.interval.ms", "200");
        rd_kafka_conf_set_stats_cb(conf, stats_cb);
        c = test_create_consumer(test_str_id_generate_tmp(), NULL, conf, NULL);

        for (i = 0; i < CONCURRENT_THREAD_CNT; i++) {
                args[i].rk    = c;
                args[i].until = test_clock() + 10 * 1000 * 1000;
                args[i].seed  = i * 100;
                if (thrd_create(&thrds[i], topic_new_thread, &args[i]) !=
                    thrd_success)
                        TEST_FAIL("Failed to create thread");
        }
        for (i = 0; i < CONCURRENT_THREAD_CNT; i++)
                thrd_join(thrds[i], NULL);

        reset_stats();
        wait_topics_freed(c);

        test_consumer_close(c);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


int main_0199_topic_free_deleted_mock(int argc, char **argv) {
        mtx_init(&stats_lock, mtx_plain);

        do_test_consumer();
        do_test_producer();
        do_test_concurrent();

        reset_stats();
        mtx_destroy(&stats_lock);

        return 0;
}
