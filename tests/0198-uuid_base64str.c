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
 * @name Verify that rd_kafka_Uuid_base64str() returns the same string as
 *       Kafka does for the same UUID.
 *
 * Kafka uses the URL-safe base64 alphabet, which has `-` and `_` in place of
 * the `+` and `/` of the standard one.
 */

/**
 * @brief The expected strings were printed by Kafka's own
 *        org.apache.kafka.common.Uuid class.
 */
static void do_test_uuid_base64str(void) {
        static const struct {
                int64_t most_significant_bits;
                int64_t least_significant_bits;
                const char *expected;
        } uuids[] = {
            /* Id of the KRaft metadata topic */
            {0, 1, "AAAAAAAAAAAAAAAAAAAAAQ"},
            /* The same in both alphabets */
            {-6980236192291403472, -6445705770441213182,
             "nyE4Kn4lSTCmjEDAqip7Ag"},
            /* With a `-` */
            {-5269759274310877001, -5315690848875842312,
             "tt4N3ELhQLe2Ot9WMPX0-A"},
            /* With a `_` */
            {1487846188434671497, -5518486246883758826,
             "FKXkObYRR4mzamX_JJ1tFg"},
            /* With both */
            {-1369509492651241719, -4965399834202702293,
             "7P6GX1X_Twm7F1sompB-Kw"},
        };
        size_t i;

        SUB_TEST_QUICK();

        for (i = 0; i < RD_ARRAYSIZE(uuids); i++) {
                rd_kafka_Uuid_t *uuid =
                    rd_kafka_Uuid_new(uuids[i].most_significant_bits,
                                      uuids[i].least_significant_bits);
                const char *str = rd_kafka_Uuid_base64str(uuid);

                TEST_ASSERT(str != NULL, "Expected %s, got NULL",
                            uuids[i].expected);
                TEST_ASSERT(!strcmp(str, uuids[i].expected),
                            "Expected %s, got %s", uuids[i].expected, str);

                rd_kafka_Uuid_destroy(uuid);
        }

        SUB_TEST_PASS();
}

int main_0198_uuid_base64str(int argc, char **argv) {
        do_test_uuid_base64str();
        return 0;
}
