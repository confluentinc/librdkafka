/*
 * librdkafka - Apache Kafka C library
 *
 * Copyright (c) 2020-2022, Magnus Edenhill
 *               2025, Confluent Inc.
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
#include "../src/rdkafka_protocol.h"

/**
 * Issue #2933: Offset commit on revoke would cause hang.
 */

#ifndef _WIN32
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#endif
#include "../src/rdendian.h"

static rd_kafka_t *c1, *c2;

static int rebalances = 0;

/* Set right before c2 is closed, so that the rebalance callback can tell the
 * close-triggered revocation apart from an ordinary one. */
static rd_bool_t c2_closing = rd_false;

static void rebalance_cb(rd_kafka_t *rk,
                         rd_kafka_resp_err_t err,
                         rd_kafka_topic_partition_list_t *parts,
                         void *opaque) {

        TEST_SAY("Rebalance for %s: %s: %d partition(s)\n", rd_kafka_name(rk),
                 rd_kafka_err2name(err), parts->cnt);
        rebalances++;
        if (err == RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS) {
                test_consumer_assign_by_rebalance_protocol("rebalance", rk,
                                                           parts);

        } else if (err == RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS) {
                rd_kafka_resp_err_t commit_err;

                TEST_CALL_ERR__(rd_kafka_position(rk, parts));

                test_consumer_unassign_by_rebalance_protocol("rebalance", rk,
                                                             parts);

                if (rk == c1)
                        return;

                /* Only c2's close-triggered revocation must reach the commit
                 * below. In the `consumer` protocol all assignors are
                 * cooperative, so the coordinator may revoke a subset of c2's
                 * partitions while c2 is still a live member, for instance to
                 * hand them over to c1 when the initial assignment was
                 * uneven. A commit from a live member is legitimate and
                 * succeeds, which would fail the assertion below for the
                 * wrong reason. */
                if (!c2_closing)
                        return;

                /* Give the closing consumer time to complete the unassignment
                 * and leave the group, so that the coming commit fails. */
                rd_sleep(5);

                /* By now the cgrp has left the group and terminated, so this
                 * commit is denied locally with _DESTROY and never reaches
                 * the broker. What this test guards is that a failed commit
                 * on revoke doesn't leave the remaining consumer's cgrp
                 * unable to transition its next assignment to fetching
                 * (issue #2933). */
                TEST_SAY("%s: Committing\n", rd_kafka_name(rk));
                commit_err = rd_kafka_commit(rk, parts, 0 /*sync*/);
                TEST_SAY("%s: Commit result: %s\n", rd_kafka_name(rk),
                         rd_kafka_err2name(commit_err));

                TEST_ASSERT(commit_err,
                            "Expected closing consumer %s's commit to "
                            "fail, but got %s",
                            rd_kafka_name(rk), rd_kafka_err2name(commit_err));

        } else {
                TEST_FAIL("Unhandled event: %s", rd_kafka_err2name(err));
        }
}


/**
 * Issue #5708: a failed internal assign of the first eager assignment
 * crashed the consumer when it had no rebalance callback.
 *
 * No librdkafka assignor produces an invalid assignment, so the group leader
 * is played by a minimal client speaking JoinGroup v0 and SyncGroup v0.
 */

static rd_atomic32_t assign_failed_cnt;

static void assign_failed_log_cb(const rd_kafka_t *rk,
                                 int level,
                                 const char *fac,
                                 const char *buf) {
        if (strstr(buf, "internal assign of 2 partition(s) failed"))
                rd_atomic32_add(&assign_failed_cnt, 1);
}

typedef struct leader_buf_s {
        char data[1024];
        size_t len;
        size_t of;
} leader_buf_t;

static void buf_write(leader_buf_t *b, const void *p, size_t len) {
        TEST_ASSERT(b->len + len <= sizeof(b->data));
        memcpy(b->data + b->len, p, len);
        b->len += len;
}

static void buf_write_i16(leader_buf_t *b, int16_t v) {
        v = htobe16(v);
        buf_write(b, &v, sizeof(v));
}

static void buf_write_i32(leader_buf_t *b, int32_t v) {
        v = htobe32(v);
        buf_write(b, &v, sizeof(v));
}

static void buf_write_str(leader_buf_t *b, const char *str) {
        buf_write_i16(b, (int16_t)strlen(str));
        buf_write(b, str, strlen(str));
}

static void buf_write_bytes(leader_buf_t *b, const leader_buf_t *bytes) {
        buf_write_i32(b, (int32_t)bytes->len);
        buf_write(b, bytes->data, bytes->len);
}

static void buf_read(leader_buf_t *b, void *p, size_t len) {
        TEST_ASSERT(b->of + len <= b->len, "response too short");
        memcpy(p, b->data + b->of, len);
        b->of += len;
}

static int16_t buf_read_i16(leader_buf_t *b) {
        int16_t v;
        buf_read(b, &v, sizeof(v));
        return be16toh(v);
}

static int32_t buf_read_i32(leader_buf_t *b) {
        int32_t v;
        buf_read(b, &v, sizeof(v));
        return be32toh(v);
}

static void buf_read_str(leader_buf_t *b, char *str, size_t size) {
        int16_t len = buf_read_i16(b);
        TEST_ASSERT(len >= 0 && (size_t)len < size);
        buf_read(b, str, len);
        str[len] = '\0';
}

static void recv_all(rd_socket_t s, char *p, size_t len) {
        while (len > 0) {
                int r = (int)recv(s, p, (int)len, 0);
                TEST_ASSERT(r > 0, "recv failed");
                p += r;
                len -= r;
        }
}

static void leader_request(rd_socket_t s,
                           int16_t ApiKey,
                           const leader_buf_t *body,
                           leader_buf_t *resp) {
        leader_buf_t req = {{0}};
        int32_t size;

        buf_write_i32(&req, 0 /*Size, updated below*/);
        buf_write_i16(&req, ApiKey);
        buf_write_i16(&req, 0 /*ApiVersion*/);
        buf_write_i32(&req, 1 /*CorrelationId*/);
        buf_write_str(&req, "leader");
        buf_write(&req, body->data, body->len);
        size = htobe32((int32_t)req.len - 4);
        memcpy(req.data, &size, sizeof(size));
        TEST_ASSERT(send(s, req.data, (int)req.len, 0) == (int)req.len,
                    "send failed");

        recv_all(s, (char *)&size, sizeof(size));
        size = be32toh(size);
        TEST_ASSERT(size > 0 && (size_t)size <= sizeof(resp->data));
        recv_all(s, resp->data, size);
        resp->len = size;
        resp->of  = 0;
        buf_read_i32(resp); /* CorrelationId */
}

static rd_bool_t is_sync_group_request(rd_kafka_mock_request_t *request,
                                       void *opaque) {
        return rd_kafka_mock_request_api_key(request) == RD_KAFKAP_SyncGroup;
}

static void do_test_first_assignment_failure_without_rebalance_cb(void) {
        rd_kafka_t *c;
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps, *topic = "eager_assign_failure";
        const char *group       = "eager_assign_failure_group";
        struct sockaddr_in addr = RD_ZERO_INIT;
        rd_kafka_conf_t *conf;
        rd_socket_t s;
        leader_buf_t body = {{0}}, metadata = {{0}}, assignment = {{0}};
        leader_buf_t resp = {{0}}, empty = {{0}};
        char leader_id[128], member_id[128], protocol[64], consumer_id[128];
        int32_t generation, member_cnt, i;
        int16_t err;

        SUB_TEST_QUICK();

        rd_atomic32_init(&assign_failed_cnt, 0);
        mcluster = test_mock_cluster_new(1, &bootstraps);
        rd_kafka_mock_topic_create(mcluster, topic, 2, 1);
        rd_kafka_mock_start_request_tracking(mcluster);

        TEST_ASSERT(strrchr(bootstraps, ':') != NULL);
        addr.sin_family      = AF_INET;
        addr.sin_addr.s_addr = inet_addr("127.0.0.1");
        addr.sin_port = htons((uint16_t)atoi(strrchr(bootstraps, ':') + 1));
        s             = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
        TEST_ASSERT(connect(s, (struct sockaddr *)&addr, sizeof(addr)) == 0,
                    "connect failed: %s", rd_socket_strerror(rd_socket_errno));

        test_conf_init(&conf, NULL, 30);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "group.protocol", "classic");
        test_conf_set(conf, "partition.assignment.strategy", "range");
        rd_kafka_conf_set_log_cb(conf, assign_failed_log_cb);
        c = test_create_consumer(group, NULL, conf, NULL);
        test_consumer_subscribe(c, topic);

        /* Join first to be elected leader, the mock coordinator then waits
         * for more members before responding. */
        buf_write_i16(&metadata, 0 /*Version*/);
        buf_write_i32(&metadata, 1 /*TopicCnt*/);
        buf_write_str(&metadata, topic);
        buf_write_i32(&metadata, -1 /*UserData*/);

        buf_write_str(&body, group);
        buf_write_i32(&body, 30000 /*SessionTimeoutMs*/);
        buf_write_str(&body, "" /*MemberId*/);
        buf_write_str(&body, "consumer");
        buf_write_i32(&body, 1 /*ProtocolCnt*/);
        buf_write_str(&body, "range");
        buf_write_bytes(&body, &metadata);

        leader_request(s, 11 /*JoinGroup*/, &body, &resp);
        err = buf_read_i16(&resp);
        TEST_ASSERT(!err, "JoinGroup failed: %d", err);
        generation = buf_read_i32(&resp);
        buf_read_str(&resp, protocol, sizeof(protocol));
        buf_read_str(&resp, leader_id, sizeof(leader_id));
        buf_read_str(&resp, member_id, sizeof(member_id));
        TEST_ASSERT(!strcmp(leader_id, member_id), "Expected to be leader");
        member_cnt = buf_read_i32(&resp);
        TEST_ASSERT(member_cnt == 2, "Expected 2 members, not %" PRId32,
                    member_cnt);
        for (i = 0; i < member_cnt; i++) {
                char id[128];
                int32_t len;

                buf_read_str(&resp, id, sizeof(id));
                len = buf_read_i32(&resp);
                resp.of += len;
                if (strcmp(id, member_id))
                        rd_snprintf(consumer_id, sizeof(consumer_id), "%s", id);
        }

        /* Assign the same partition twice to the consumer */
        buf_write_i16(&assignment, 0 /*Version*/);
        buf_write_i32(&assignment, 1 /*TopicCnt*/);
        buf_write_str(&assignment, topic);
        buf_write_i32(&assignment, 2 /*PartitionCnt*/);
        buf_write_i32(&assignment, 0);
        buf_write_i32(&assignment, 0);
        buf_write_i32(&assignment, -1 /*UserData*/);

        body.len = 0;
        buf_write_str(&body, group);
        buf_write_i32(&body, generation);
        buf_write_str(&body, member_id);
        buf_write_i32(&body, 2 /*AssignmentCnt*/);
        buf_write_str(&body, consumer_id);
        buf_write_bytes(&body, &assignment);
        buf_write_str(&body, member_id);
        buf_write_bytes(&body, &empty);

        /* The group is synced as soon as all members have an assignment,
         * so wait for the consumer to be waiting for its own. */
        test_mock_wait_matching_requests(mcluster, 1, 500,
                                         is_sync_group_request, NULL);

        leader_request(s, 14 /*SyncGroup*/, &body, &resp);
        err = buf_read_i16(&resp);
        TEST_ASSERT(!err, "SyncGroup failed: %d", err);

        for (i = 0; i < 100 && !rd_atomic32_get(&assign_failed_cnt); i++)
                test_consumer_poll_no_msgs("eager", c, 0, 100);
        TEST_ASSERT(rd_atomic32_get(&assign_failed_cnt) > 0,
                    "Expected the assignment to fail");

        rd_socket_close(s);
        rd_kafka_destroy(c);
        test_mock_cluster_destroy(mcluster);

        SUB_TEST_PASS();
}


int main_0118_commit_rebalance(int argc, char **argv) {
        const char *topic = test_mk_topic_name(__FUNCTION__, 1);
        rd_kafka_conf_t *conf;
        const int msgcnt          = 1000;
        const int exp_msg_cnt_pre = 10;
        int exp_msg_cnt_post      = msgcnt;
        int exp_msg_cnt_c1_pre    = exp_msg_cnt_pre;
        int exp_msg_cnt_c2_pre    = exp_msg_cnt_pre;

        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "enable.auto.commit", "false");
        test_conf_set(conf, "auto.offset.reset", "earliest");
        rd_kafka_conf_set_rebalance_cb(conf, rebalance_cb);

        test_produce_msgs_easy_v(topic, 0, RD_KAFKA_PARTITION_UA, 0, msgcnt, 10,
                                 NULL);

        c1 = test_create_consumer(topic, rebalance_cb, rd_kafka_conf_dup(conf),
                                  NULL);
        c2 = test_create_consumer(topic, rebalance_cb, conf, NULL);

        test_consumer_subscribe(c1, topic);
        test_consumer_subscribe(c2, topic);

        while (exp_msg_cnt_c1_pre > 0 || exp_msg_cnt_c2_pre > 0) {
                if (exp_msg_cnt_c1_pre > 0 ||
                    exp_msg_cnt_c2_pre == exp_msg_cnt_pre) {
                        exp_msg_cnt_c1_pre -=
                            test_consumer_poll_once(c1, NULL, 100);
                        if (exp_msg_cnt_c2_pre == exp_msg_cnt_pre)
                                /* Slow down consumption until both have
                                 * partitions assigned. */
                                rd_usleep(100 * 1000, 0);
                }
                if (exp_msg_cnt_c2_pre > 0 ||
                    exp_msg_cnt_c1_pre == exp_msg_cnt_pre) {
                        exp_msg_cnt_c2_pre -=
                            test_consumer_poll_once(c2, NULL, 100);
                        if (exp_msg_cnt_c1_pre == exp_msg_cnt_pre)
                                /* Slow down consumption until both have
                                 * partitions assigned. */
                                rd_usleep(100 * 1000, 0);
                }
        }

        /* Trigger rebalance */
        c2_closing = rd_true;
        test_consumer_close(c2);
        rd_kafka_destroy(c2);

        /* Since all the assignors in the `consumer` protocol are COOPERATIVE
         * only the new partitions are assigned to the consumer. All the
         * previously assigned partitions will start consuming from the last
         * offset. */
        if (!test_consumer_group_protocol_classic())
                exp_msg_cnt_post =
                    msgcnt - exp_msg_cnt_pre + exp_msg_cnt_c1_pre;

        /* Since no offsets were successfully committed the remaining consumer
         * should be able to receive all messages. */
        test_consumer_poll("C1.POST", c1, 0, -1, -1, exp_msg_cnt_post, NULL);

        rd_kafka_destroy(c1);

        return 0;
}

int main_0118_commit_rebalance_mock(int argc, char **argv) {
        TEST_SKIP_MOCK_CLUSTER(0);

        do_test_first_assignment_failure_without_rebalance_cb();

        return 0;
}
