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


int main_0198_topic_free_deleted_mock(int argc, char **argv) {
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        rd_kafka_conf_t *conf;
        rd_kafka_t *c;
        rd_kafka_topic_partition_list_t *subs;
        char topics[TOPIC_CNT][96];
        int i, cnt;
        int64_t timeout;

        mtx_init(&stats_lock, mtx_plain);
        rd_snprintf(topic_base, sizeof(topic_base), "%s",
                    test_mk_topic_name("0198", 1));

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
        timeout = test_clock() + FREE_TIMEOUT_S * 1000 * 1000;
        while ((cnt = topic_obj_cnt()) != 0 && test_clock() < timeout) {
                rd_kafka_message_t *rkm = rd_kafka_consumer_poll(c, 100);
                if (rkm)
                        rd_kafka_message_destroy(rkm);
        }

        TEST_SAY("Topic objects with the topics deleted: %d\n", cnt);
        TEST_ASSERT(cnt == 0,
                    "%d topic objects of the deleted topics are not freed",
                    cnt);

        test_consumer_close(c);
        rd_kafka_destroy(c);
        free(last_stats);
        last_stats = NULL;
        mtx_destroy(&stats_lock);
        test_mock_cluster_destroy(mcluster);

        return 0;
}
