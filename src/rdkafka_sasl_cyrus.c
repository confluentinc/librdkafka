/*
 * librdkafka - The Apache Kafka C/C++ library
 *
 * Copyright (c) 2015-2022, Magnus Edenhill
 *               2023, Confluent Inc.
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

#include "rdkafka_int.h"
#include "rdkafka_transport.h"
#include "rdkafka_transport_int.h"
#include "rdkafka_sasl.h"
#include "rdkafka_sasl_int.h"
#include "rdstring.h"
#include "rdunittest.h"

#if defined(__FreeBSD__) || defined(__OpenBSD__)
#include <sys/wait.h> /* For WIF.. */
#endif

#ifdef __APPLE__
/* Apple has deprecated most of the SASL API for unknown reason,
 * silence those warnings. */
#pragma clang diagnostic ignored "-Wdeprecated-declarations"
#endif

#include <sasl/sasl.h>

#ifdef __linux__
#include <sched.h>    /* For clone() */
#include <sys/wait.h> /* For waitpid() and __WALL */
#include <fcntl.h>    /* For O_CLOEXEC */
#include <unistd.h>   /* For execve(), _exit(), pipe2() and environ */
#include <signal.h>   /* For signal masks, and the unit test's handler */
#endif

/**
 * @brief Process-global lock to avoid simultaneous invocation of
 *        kinit.cmd when refreshing the tickets, which could lead to
 *        kinit cache corruption.
 */
static mtx_t rd_kafka_sasl_cyrus_kinit_lock;

/**
 * @struct Per-client-instance handle
 */
typedef struct rd_kafka_sasl_cyrus_handle_s {
        rd_kafka_timer_t kinit_refresh_tmr;
        rd_atomic32_t ready; /**< First kinit command has finished, or there
                              *   is no kinit command. */
} rd_kafka_sasl_cyrus_handle_t;

/**
 * @struct Per-connection state
 */
typedef struct rd_kafka_sasl_cyrus_state_s {
        sasl_conn_t *conn;
        sasl_callback_t callbacks[16];
} rd_kafka_sasl_cyrus_state_t;



/**
 * Handle received frame from broker.
 */
static int rd_kafka_sasl_cyrus_recv(struct rd_kafka_transport_s *rktrans,
                                    const void *buf,
                                    size_t size,
                                    char *errstr,
                                    size_t errstr_size) {
        rd_kafka_sasl_cyrus_state_t *state = rktrans->rktrans_sasl.state;
        int r;
        int sendcnt = 0;

        if (rktrans->rktrans_sasl.complete && size == 0)
                goto auth_successful;

        do {
                sasl_interact_t *interact = NULL;
                const char *out;
                unsigned int outlen;

                mtx_lock(&rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.lock);
                r = sasl_client_step(state->conn, size > 0 ? buf : NULL, size,
                                     &interact, &out, &outlen);
                mtx_unlock(&rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.lock);

                if (r >= 0) {
                        /* Note: outlen may be 0 here for an empty response */
                        if (rd_kafka_sasl_send(rktrans, out, outlen, errstr,
                                               errstr_size) == -1)
                                return -1;
                        sendcnt++;
                }

                if (r == SASL_INTERACT)
                        rd_rkb_dbg(rktrans->rktrans_rkb, SECURITY, "SASL",
                                   "SASL_INTERACT: %lu %s, %s, %s, %p",
                                   interact->id, interact->challenge,
                                   interact->prompt, interact->defresult,
                                   interact->result);

        } while (r == SASL_INTERACT);

        if (r == SASL_CONTINUE)
                return 0; /* Wait for more data from broker */
        else if (r != SASL_OK) {
                rd_snprintf(errstr, errstr_size,
                            "SASL handshake failed (step): %s",
                            sasl_errdetail(state->conn));
                return -1;
        }

        if (!rktrans->rktrans_sasl.complete && sendcnt > 0) {
                /* With SaslAuthenticateRequest Kafka protocol framing
                 * we'll get a Response back after authentication is done,
                 * which should not be processed by Cyrus, but we still
                 * need to wait for the response to propgate its error,
                 * if any, before authentication is considered done.
                 *
                 * The legacy framing does not have a final broker->client
                 * response. */
                rktrans->rktrans_sasl.complete = 1;

                if (rktrans->rktrans_rkb->rkb_features &
                    RD_KAFKA_FEATURE_SASL_AUTH_REQ) {
                        rd_rkb_dbg(rktrans->rktrans_rkb, SECURITY, "SASL",
                                   "%s authentication complete but awaiting "
                                   "final response from broker",
                                   rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl
                                       .mechanisms);
                        return 0;
                }
        }

        /* Authentication successful */
auth_successful:
        if (rktrans->rktrans_rkb->rkb_rk->rk_conf.debug &
            RD_KAFKA_DBG_SECURITY) {
                const char *user, *mech, *authsrc;

                mtx_lock(&rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.lock);
                if (sasl_getprop(state->conn, SASL_USERNAME,
                                 (const void **)&user) != SASL_OK)
                        user = "(unknown)";
                mtx_unlock(&rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.lock);

                if (sasl_getprop(state->conn, SASL_MECHNAME,
                                 (const void **)&mech) != SASL_OK)
                        mech = "(unknown)";

                if (sasl_getprop(state->conn, SASL_AUTHSOURCE,
                                 (const void **)&authsrc) != SASL_OK)
                        authsrc = "(unknown)";

                rd_rkb_dbg(rktrans->rktrans_rkb, SECURITY, "SASL",
                           "Authenticated as %s using %s (%s)", user, mech,
                           authsrc);
        }

        rd_kafka_sasl_auth_done(rktrans);

        return 0;
}



static ssize_t
render_callback(const char *key, char *buf, size_t size, void *opaque) {
        rd_kafka_t *rk = opaque;
        rd_kafka_conf_res_t res;
        size_t destsize = size;

        /* Try config lookup. */
        res = rd_kafka_conf_get(&rk->rk_conf, key, buf, &destsize);
        if (res != RD_KAFKA_CONF_OK)
                return -1;

        /* Dont include \0 in returned size */
        return (destsize > 0 ? destsize - 1 : destsize);
}


#ifdef __linux__
/**
 * @brief Size of each of the two stacks used to start the processes that
 *        run the kinit command. Neither process does more than a few
 *        system calls before it calls execve() or _exit(), so a small stack
 *        is plenty.
 */
#define RD_KAFKA_SASL_CYRUS_KINIT_STACK_SIZE (64 * 1024)

/**
 * @brief What the intermediate process sends back through the pipe: the
 *        shell's wait status, or the errno of the call that failed.
 */
typedef struct rd_kafka_sasl_cyrus_kinit_result_s {
        int status; /**< The shell's wait status, if err is 0. */
        int err;    /**< errno of a failed clone() or waitpid(), else 0. */
} rd_kafka_sasl_cyrus_kinit_result_t;

/**
 * @brief Everything the two new processes need, prepared before either is
 *        started. Each process works on its own copy of this.
 */
typedef struct rd_kafka_sasl_cyrus_kinit_job_s {
        char *argv[4];       /**< "sh", "-c", the command, and NULL. */
        char *shell_stack;   /**< The stack the shell's process starts on. */
        int result_fd;       /**< The write end of the pipe. */
        sigset_t shell_mask; /**< The signal mask the shell starts with:
                              *   that of the thread refreshing the ticket,
                              *   as under system(). */
} rd_kafka_sasl_cyrus_kinit_job_t;

/**
 * @brief Runs in the shell's process, the grandchild: puts back the
 *        signal mask of the thread that is refreshing the ticket and
 *        replaces this process with "/bin/sh -c <command>".
 *
 * The process is a copy of a process that had other threads, so until
 * execve() it may only call functions that are safe to call in a signal
 * handler. Everything it needs was prepared beforehand.
 */
static int rd_kafka_sasl_cyrus_kinit_shell(void *arg) {
        rd_kafka_sasl_cyrus_kinit_job_t *job = arg;

        sigprocmask(SIG_SETMASK, &job->shell_mask, NULL);
        execve("/bin/sh", job->argv, environ);

        /* The exit code system() gives when the shell cannot be run. */
        _exit(127);
}

/**
 * @brief Runs in the intermediate process, the child: starts the shell's
 *        process, waits for it, and sends its wait status back through the
 *        pipe.
 *
 * This process never calls execve(), so it keeps the exit signal of 0 it
 * was started with, and its exit sends no signal to the application. The
 * shell's process is its child, not the application's, so the SIGCHLD the
 * shell's exit sends comes here. Every signal is blocked here, so that
 * SIGCHLD, like any other signal, is never handled: no copy of an
 * application's signal handler can run in this process.
 */
static int rd_kafka_sasl_cyrus_kinit_intermediate(void *arg) {
        rd_kafka_sasl_cyrus_kinit_job_t *job = arg;
        rd_kafka_sasl_cyrus_kinit_result_t result;
        sigset_t all_signals;
        pid_t shell;

        sigfillset(&all_signals);
        sigprocmask(SIG_SETMASK, &all_signals, NULL);

        result.status = 0;
        result.err    = 0;

        /* Started as fork() would start it: its own copy of memory, and
         * SIGCHLD to this process when it exits. */
        shell = clone(rd_kafka_sasl_cyrus_kinit_shell,
                      job->shell_stack + RD_KAFKA_SASL_CYRUS_KINIT_STACK_SIZE,
                      SIGCHLD, job);
        if (shell == -1)
                result.err = errno;
        else if (waitpid(shell, &result.status, 0) == -1)
                result.err = errno;

        if (write(job->result_fd, &result, sizeof(result)) !=
            (ssize_t)sizeof(result))
                _exit(1);
        _exit(0);
}

/**
 * @brief Runs \p cmd with "/bin/sh -c" and waits for it, as system() does,
 *        but without sending SIGCHLD to the application.
 *
 * When a process started by system() exits, the kernel sends SIGCHLD to its
 * parent, the application's process. librdkafka's own threads block
 * SIGCHLD, but the application's threads usually do not, so an
 * application's SIGCHLD handler was called each time the ticket was
 * refreshed (#4830). An application whose handler reaps every child with
 * waitpid(-1, ...) could also reap system()'s child first, and system() then
 * failed with ECHILD.
 *
 * clone() lets the caller choose the signal a child sends when it exits,
 * and 0 means none. But that holds only until the child calls execve():
 * the kernel then sets the exit signal back to SIGCHLD (de_thread() in
 * fs/exec.c, "tsk->exit_signal = SIGCHLD"), which the clone(2) manual page
 * does not mention. So the process that becomes the shell must not be the
 * application's child. There are three generations instead:
 *
 *   - this process, the application's, starts an intermediate process with
 *     clone() and an exit signal of 0;
 *   - the intermediate process never calls execve(), so its exit sends no
 *     signal. It starts the shell's process as its own child, in the way
 *     fork() would, and waits for it;
 *   - the shell's process calls execve() to become "/bin/sh -c <command>".
 *     Its exit sends SIGCHLD to the intermediate process, which blocks it.
 *
 * The intermediate process sends the shell's wait status back through a
 * pipe, and this process then waits for the intermediate process with
 * __WALL. waitpid() without __WALL does not see a child whose exit signal
 * is not SIGCHLD, so an application's own reaping of its children cannot
 * take the intermediate process either.
 *
 * Neither new process shares memory with this one (no CLONE_VM): each has
 * its own copy, as after fork(), so nothing either does can affect this
 * process. Both exist only while the command runs.
 *
 * @returns the shell's wait status, with the same meaning as system()'s
 *          return value, or -1 with errno set.
 */
static int rd_kafka_sasl_cyrus_kinit_run(char *cmd) {
        rd_kafka_sasl_cyrus_kinit_job_t job;
        rd_kafka_sasl_cyrus_kinit_result_t result;
        char *stacks;
        int pipe_fds[2];
        pid_t intermediate;
        ssize_t r;
        int ignored_status;
        int clone_errno;

        job.argv[0] = (char *)"sh";
        job.argv[1] = (char *)"-c";
        job.argv[2] = cmd;
        job.argv[3] = NULL;
        pthread_sigmask(SIG_SETMASK, NULL, &job.shell_mask);

        /* Closed on execve(), so the shell and kinit do not inherit it. */
        if (pipe2(pipe_fds, O_CLOEXEC) == -1)
                return -1;
        job.result_fd = pipe_fds[1];

        /* One allocation for both stacks: the intermediate process starts
         * on the first, the shell's process on the second. */
        stacks          = rd_malloc(2 * RD_KAFKA_SASL_CYRUS_KINIT_STACK_SIZE);
        job.shell_stack = stacks + RD_KAFKA_SASL_CYRUS_KINIT_STACK_SIZE;

        /* A new process is given the top of its stack, because the stack
         * grows down on every processor librdkafka is built for. The flags
         * are 0: no CLONE_ options and, in the lowest byte, no exit
         * signal. */
        intermediate =
            clone(rd_kafka_sasl_cyrus_kinit_intermediate,
                  stacks + RD_KAFKA_SASL_CYRUS_KINIT_STACK_SIZE, 0, &job);
        clone_errno = errno;

        /* The intermediate process has its own copy of both stacks, so this
         * process's copy is no longer needed whether or not clone()
         * succeeded. Closing the write end here means the read below ends
         * if the intermediate process exits without writing. */
        rd_free(stacks);
        close(pipe_fds[1]);

        if (intermediate == -1) {
                close(pipe_fds[0]);
                errno = clone_errno;
                return -1;
        }

        do
                r = read(pipe_fds[0], &result, sizeof(result));
        while (r == -1 && errno == EINTR);
        close(pipe_fds[0]);

        while (waitpid(intermediate, &ignored_status, __WALL) == -1 &&
               errno == EINTR)
                ;

        if (r != (ssize_t)sizeof(result)) {
                /* The intermediate process ended without reporting. */
                errno = EIO;
                return -1;
        }
        if (result.err) {
                errno = result.err;
                return -1;
        }
        return result.status;
}
#endif


/**
 * @brief Execute kinit to refresh ticket.
 *
 * @returns 0 on success, -1 on error.
 *
 * @locality rdkafka main thread
 */
static int rd_kafka_sasl_cyrus_kinit_refresh(rd_kafka_t *rk) {
        rd_kafka_sasl_cyrus_handle_t *handle = rk->rk_sasl.handle;
        int r;
        char *cmd;
        char errstr[128];
        rd_ts_t ts_start;
        int duration;

        /* Build kinit refresh command line using string rendering and config */
        cmd = rd_string_render(rk->rk_conf.sasl.kinit_cmd, errstr,
                               sizeof(errstr), render_callback, rk);
        if (!cmd) {
                rd_kafka_log(rk, LOG_ERR, "SASLREFRESH",
                             "Failed to construct kinit command "
                             "from sasl.kerberos.kinit.cmd template: %s",
                             errstr);
                return -1;
        }

        /* Execute kinit */
        rd_kafka_dbg(rk, SECURITY, "SASLREFRESH",
                     "Refreshing Kerberos ticket with command: %s", cmd);

        ts_start = rd_clock();

        /* Prevent multiple simultaneous refreshes by the same process to
         * avoid Kerberos credential cache corruption. */
        mtx_lock(&rd_kafka_sasl_cyrus_kinit_lock);
#ifdef __linux__
        r = rd_kafka_sasl_cyrus_kinit_run(cmd);
#else
        /* Elsewhere the command is still run with system(), so the
         * application is sent SIGCHLD each time the ticket is refreshed.
         *
         * FreeBSD and NetBSD could avoid it as Linux does. FreeBSD's
         * pdfork(2) says "Processes created via pdfork() will not cause
         * SIGCHLD on termination", and the child can still be waited for
         * with waitpid() if PD_NOWAITPID is not given. NetBSD's clone(2)
         * takes the exit signal in the lower 8 bits of its flags, and its
         * waitpid(2) has __WALL. Neither is done here: librdkafka's CI
         * builds on neither system, so the code could not be tested, and how
         * much librdkafka is used with Kerberos on them is not known (#4830).
         *
         * OpenBSD and macOS have no way to start a child that sends no
         * SIGCHLD when it exits. */
        r = system(cmd);
#endif
        mtx_unlock(&rd_kafka_sasl_cyrus_kinit_lock);

        duration = (int)((rd_clock() - ts_start) / 1000);
        if (duration > 5000)
                rd_kafka_log(rk, LOG_WARNING, "SASLREFRESH",
                             "Slow Kerberos ticket refresh: %dms: %s", duration,
                             cmd);

        /* Regardless of outcome from the kinit command (it can fail
         * even if the ticket is available), we now allow broker connections. */
        if (rd_atomic32_add(&handle->ready, 1) == 1) {
                rd_kafka_dbg(rk, SECURITY, "SASLREFRESH",
                             "First kinit command finished: waking up "
                             "broker threads");
                rd_kafka_all_brokers_wakeup(rk, RD_KAFKA_BROKER_STATE_INIT,
                                            "Kerberos ticket refresh");
        }

        if (r == -1) {
                if (errno == ECHILD) {
                        rd_kafka_log(rk, LOG_WARNING, "SASLREFRESH",
                                     "Kerberos ticket refresh command "
                                     "returned ECHILD: %s: exit status "
                                     "unknown, assuming success",
                                     cmd);
                } else {
                        rd_kafka_log(rk, LOG_ERR, "SASLREFRESH",
                                     "Kerberos ticket refresh failed: %s: %s",
                                     cmd, rd_strerror(errno));
                        rd_free(cmd);
                        return -1;
                }
        } else if (WIFSIGNALED(r)) {
                rd_kafka_log(rk, LOG_ERR, "SASLREFRESH",
                             "Kerberos ticket refresh failed: %s: "
                             "received signal %d",
                             cmd, WTERMSIG(r));
                rd_free(cmd);
                return -1;
        } else if (WIFEXITED(r) && WEXITSTATUS(r) != 0) {
                rd_kafka_log(rk, LOG_ERR, "SASLREFRESH",
                             "Kerberos ticket refresh failed: %s: "
                             "exited with code %d",
                             cmd, WEXITSTATUS(r));
                rd_free(cmd);
                return -1;
        }

        rd_free(cmd);

        rd_kafka_dbg(rk, SECURITY, "SASLREFRESH",
                     "Kerberos ticket refreshed in %dms", duration);
        return 0;
}


/**
 * @brief Refresh timer callback
 *
 * @locality rdkafka main thread
 */
static void rd_kafka_sasl_cyrus_kinit_refresh_tmr_cb(rd_kafka_timers_t *rkts,
                                                     void *arg) {
        rd_kafka_t *rk = arg;

        rd_kafka_sasl_cyrus_kinit_refresh(rk);
}



/**
 *
 * libsasl callbacks
 *
 */
static RD_UNUSED int rd_kafka_sasl_cyrus_cb_getopt(void *context,
                                                   const char *plugin_name,
                                                   const char *option,
                                                   const char **result,
                                                   unsigned *len) {
        rd_kafka_transport_t *rktrans = context;

        if (!strcmp(option, "client_mech_list"))
                *result = "GSSAPI";
        if (!strcmp(option, "canon_user_plugin"))
                *result = "INTERNAL";

        if (*result && len)
                *len = strlen(*result);

        rd_rkb_dbg(rktrans->rktrans_rkb, SECURITY, "LIBSASL",
                   "CB_GETOPT: plugin %s, option %s: returning %s", plugin_name,
                   option, *result);

        return SASL_OK;
}

static int
rd_kafka_sasl_cyrus_cb_log(void *context, int level, const char *message) {
        rd_kafka_transport_t *rktrans = context;

        /* Provide a more helpful error message in case Kerberos
         * plugins are missing. */
        if (strstr(message, "No worthy mechs found") &&
            strstr(rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.mechanisms,
                   "GSSAPI"))
                message =
                    "Cyrus/libsasl2 is missing a GSSAPI module: "
                    "make sure the libsasl2-modules-gssapi-mit or "
                    "cyrus-sasl-gssapi packages are installed";

        /* Treat the "client step" log messages as debug. */
        if (level >= LOG_DEBUG || !strncmp(message, "GSSAPI client step ", 19))
                rd_rkb_dbg(rktrans->rktrans_rkb, SECURITY, "LIBSASL", "%s",
                           message);
        else
                rd_rkb_log(rktrans->rktrans_rkb, level, "LIBSASL", "%s",
                           message);

        return SASL_OK;
}


static int rd_kafka_sasl_cyrus_cb_getsimple(void *context,
                                            int id,
                                            const char **result,
                                            unsigned *len) {
        rd_kafka_transport_t *rktrans = context;

        switch (id) {
        case SASL_CB_USER:
        case SASL_CB_AUTHNAME:
                /* Since cyrus expects the returned pointer to be stable
                 * and not have its content changed, but the username
                 * and password may be updated at anytime by the application
                 * calling sasl_set_credentials(), we need to lock
                 * rk_conf.sasl.lock before each call into cyrus-sasl.
                 * So when we get here the lock is already held. */
                *result = rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.username;
                break;

        default:
                *result = NULL;
                break;
        }

        if (len)
                *len = *result ? strlen(*result) : 0;

        rd_rkb_dbg(rktrans->rktrans_rkb, SECURITY, "LIBSASL",
                   "CB_GETSIMPLE: id 0x%x: returning %s", id, *result);

        return *result ? SASL_OK : SASL_FAIL;
}


static int rd_kafka_sasl_cyrus_cb_getsecret(sasl_conn_t *conn,
                                            void *context,
                                            int id,
                                            sasl_secret_t **psecret) {
        rd_kafka_transport_t *rktrans = context;
        const char *password;

        /* rk_conf.sasl.lock is already locked */
        password = rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.password;

        if (!password) {
                *psecret = NULL;
        } else {
                size_t passlen = strlen(password);
                *psecret = rd_realloc(*psecret, sizeof(**psecret) + passlen);
                (*psecret)->len = passlen;
                memcpy((*psecret)->data, password, passlen);
        }

        rd_rkb_dbg(rktrans->rktrans_rkb, SECURITY, "LIBSASL",
                   "CB_GETSECRET: id 0x%x: returning %s", id,
                   *psecret ? "(hidden)" : "NULL");

        return SASL_OK;
}

static int rd_kafka_sasl_cyrus_cb_chalprompt(void *context,
                                             int id,
                                             const char *challenge,
                                             const char *prompt,
                                             const char *defres,
                                             const char **result,
                                             unsigned *len) {
        rd_kafka_transport_t *rktrans = context;

        *result = "min_chalprompt";
        *len    = strlen(*result);

        rd_rkb_dbg(rktrans->rktrans_rkb, SECURITY, "LIBSASL",
                   "CB_CHALPROMPT: id 0x%x, challenge %s, prompt %s, "
                   "default %s: returning %s",
                   id, challenge, prompt, defres, *result);

        return SASL_OK;
}

static int rd_kafka_sasl_cyrus_cb_getrealm(void *context,
                                           int id,
                                           const char **availrealms,
                                           const char **result) {
        rd_kafka_transport_t *rktrans = context;

        *result = *availrealms;

        rd_rkb_dbg(rktrans->rktrans_rkb, SECURITY, "LIBSASL",
                   "CB_GETREALM: id 0x%x: returning %s", id, *result);

        return SASL_OK;
}


static RD_UNUSED int rd_kafka_sasl_cyrus_cb_canon(sasl_conn_t *conn,
                                                  void *context,
                                                  const char *in,
                                                  unsigned inlen,
                                                  unsigned flags,
                                                  const char *user_realm,
                                                  char *out,
                                                  unsigned out_max,
                                                  unsigned *out_len) {
        rd_kafka_transport_t *rktrans = context;

        if (strstr(rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.mechanisms,
                   "GSSAPI")) {
                *out_len = rd_snprintf(
                    out, out_max, "%s",
                    rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.principal);
        } else if (!strcmp(
                       rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.mechanisms,
                       "PLAIN")) {
                *out_len = rd_snprintf(out, out_max, "%.*s", inlen, in);
        } else
                out = NULL;

        rd_rkb_dbg(
            rktrans->rktrans_rkb, SECURITY, "LIBSASL",
            "CB_CANON: flags 0x%x, \"%.*s\" @ \"%s\": returning \"%.*s\"",
            flags, (int)inlen, in, user_realm, (int)(*out_len), out);

        return out ? SASL_OK : SASL_FAIL;
}


static void rd_kafka_sasl_cyrus_close(struct rd_kafka_transport_s *rktrans) {
        rd_kafka_sasl_cyrus_state_t *state = rktrans->rktrans_sasl.state;

        if (!state)
                return;

        if (state->conn) {
                mtx_lock(&rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.lock);
                sasl_dispose(&state->conn);
                mtx_unlock(&rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.lock);
        }
        rd_free(state);
        rktrans->rktrans_sasl.state = NULL;
}


/**
 * Initialize and start SASL authentication.
 *
 * Returns 0 on successful init and -1 on error.
 *
 * Locality: broker thread
 */
static int rd_kafka_sasl_cyrus_client_new(rd_kafka_transport_t *rktrans,
                                          const char *hostname,
                                          char *errstr,
                                          size_t errstr_size) {
        int r;
        rd_kafka_sasl_cyrus_state_t *state;
        rd_kafka_broker_t *rkb        = rktrans->rktrans_rkb;
        rd_kafka_t *rk                = rkb->rkb_rk;
        sasl_callback_t callbacks[16] = {
            // { SASL_CB_GETOPT, (void *)rd_kafka_sasl_cyrus_cb_getopt, rktrans
            // },
            {SASL_CB_LOG, (void *)rd_kafka_sasl_cyrus_cb_log, rktrans},
            {SASL_CB_AUTHNAME, (void *)rd_kafka_sasl_cyrus_cb_getsimple,
             rktrans},
            {SASL_CB_PASS, (void *)rd_kafka_sasl_cyrus_cb_getsecret, rktrans},
            {SASL_CB_ECHOPROMPT, (void *)rd_kafka_sasl_cyrus_cb_chalprompt,
             rktrans},
            {SASL_CB_GETREALM, (void *)rd_kafka_sasl_cyrus_cb_getrealm,
             rktrans},
            {SASL_CB_CANON_USER, (void *)rd_kafka_sasl_cyrus_cb_canon, rktrans},
            {SASL_CB_LIST_END}};

        state                       = rd_calloc(1, sizeof(*state));
        rktrans->rktrans_sasl.state = state;

        /* SASL_CB_USER is needed for PLAIN but breaks GSSAPI */
        if (!strcmp(rk->rk_conf.sasl.mechanisms, "PLAIN")) {
                int endidx;
                /* Find end of callbacks array */
                for (endidx = 0; callbacks[endidx].id != SASL_CB_LIST_END;
                     endidx++)
                        ;

                callbacks[endidx].id = SASL_CB_USER;
                callbacks[endidx].proc =
                    (void *)rd_kafka_sasl_cyrus_cb_getsimple;
                callbacks[endidx].context = rktrans;
                endidx++;
                callbacks[endidx].id = SASL_CB_LIST_END;
        }

        memcpy(state->callbacks, callbacks, sizeof(callbacks));

        mtx_lock(&rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.lock);
        r = sasl_client_new(rk->rk_conf.sasl.service_name, hostname, NULL,
                            NULL, /* no local & remote IP checks */
                            state->callbacks, 0, &state->conn);
        mtx_unlock(&rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.lock);
        if (r != SASL_OK) {
                rd_snprintf(errstr, errstr_size, "%s",
                            sasl_errstring(r, NULL, NULL));
                return -1;
        }

        if (rk->rk_conf.debug & RD_KAFKA_DBG_SECURITY) {
                const char *avail_mechs;
                sasl_listmech(state->conn, NULL, NULL, " ", NULL, &avail_mechs,
                              NULL, NULL);
                rd_rkb_dbg(rkb, SECURITY, "SASL",
                           "My supported SASL mechanisms: %s", avail_mechs);
        }

        do {
                const char *out;
                unsigned int outlen;
                const char *mech = NULL;

                mtx_lock(&rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.lock);
                r = sasl_client_start(state->conn, rk->rk_conf.sasl.mechanisms,
                                      NULL, &out, &outlen, &mech);
                mtx_unlock(&rktrans->rktrans_rkb->rkb_rk->rk_conf.sasl.lock);

                if (r >= 0)
                        if (rd_kafka_sasl_send(rktrans, out, outlen, errstr,
                                               errstr_size))
                                return -1;
        } while (r == SASL_INTERACT);

        if (r == SASL_OK) {
                /* PLAIN is appearantly done here, but we still need to make
                 * sure the PLAIN frame is sent and we get a response back (but
                 * we must not pass the response to libsasl or it will fail). */
                rktrans->rktrans_sasl.complete = 1;
                return 0;

        } else if (r != SASL_CONTINUE) {
                rd_snprintf(errstr, errstr_size,
                            "SASL handshake failed (start (%d)): %s", r,
                            sasl_errdetail(state->conn));
                return -1;
        }

        return 0;
}


/**
 * @brief SASL/GSSAPI is ready when at least one kinit command has been
 *        executed (regardless of exit status).
 */
static rd_bool_t rd_kafka_sasl_cyrus_ready(rd_kafka_t *rk) {
        rd_kafka_sasl_cyrus_handle_t *handle = rk->rk_sasl.handle;
        if (!rk->rk_conf.sasl.relogin_min_time)
                return rd_true;
        if (!handle)
                return rd_false;

        return rd_atomic32_get(&handle->ready) > 0;
}

/**
 * @brief Per-client-instance initializer
 */
static int
rd_kafka_sasl_cyrus_init(rd_kafka_t *rk, char *errstr, size_t errstr_size) {
        rd_kafka_sasl_cyrus_handle_t *handle;

        if (!rk->rk_conf.sasl.relogin_min_time || !rk->rk_conf.sasl.kinit_cmd ||
            strcmp(rk->rk_conf.sasl.mechanisms, "GSSAPI"))
                return 0; /* kinit not configured, no need to start timer */

        handle             = rd_calloc(1, sizeof(*handle));
        rk->rk_sasl.handle = handle;

        rd_kafka_timer_start(&rk->rk_timers, &handle->kinit_refresh_tmr,
                             rk->rk_conf.sasl.relogin_min_time * 1000ll,
                             rd_kafka_sasl_cyrus_kinit_refresh_tmr_cb, rk);

        /* Kick off the timer immediately to refresh the ticket.
         * (Timer is triggered from the main loop). */
        rd_kafka_timer_override_once(&rk->rk_timers, &handle->kinit_refresh_tmr,
                                     0 /*immediately*/);

        return 0;
}


/**
 * @brief Per-client-instance destructor
 */
static void rd_kafka_sasl_cyrus_term(rd_kafka_t *rk) {
        rd_kafka_sasl_cyrus_handle_t *handle = rk->rk_sasl.handle;

        if (!handle)
                return;

        rd_kafka_timer_stop(&rk->rk_timers, &handle->kinit_refresh_tmr, 1);
        rd_free(handle);
        rk->rk_sasl.handle = NULL;
}


static int rd_kafka_sasl_cyrus_conf_validate(rd_kafka_t *rk,
                                             char *errstr,
                                             size_t errstr_size) {

        if (strcmp(rk->rk_conf.sasl.mechanisms, "GSSAPI"))
                return 0;

        if (rk->rk_conf.sasl.relogin_min_time && rk->rk_conf.sasl.kinit_cmd) {
                char *cmd;
                char tmperr[128];

                cmd = rd_string_render(rk->rk_conf.sasl.kinit_cmd, tmperr,
                                       sizeof(tmperr), render_callback, rk);

                if (!cmd) {
                        rd_snprintf(errstr, errstr_size,
                                    "Invalid sasl.kerberos.kinit.cmd value: %s",
                                    tmperr);
                        return -1;
                }

                rd_free(cmd);
        }

        return 0;
}


/**
 * Global SASL termination.
 */
void rd_kafka_sasl_cyrus_global_term(void) {
        /* NOTE: Should not be called since the application may be using SASL
         * too*/
        /* sasl_done(); */
        mtx_destroy(&rd_kafka_sasl_cyrus_kinit_lock);
}


/**
 * Global SASL init, called once per runtime.
 */
int rd_kafka_sasl_cyrus_global_init(void) {
        int r;

        mtx_init(&rd_kafka_sasl_cyrus_kinit_lock, mtx_plain);

        r = sasl_client_init(NULL);
        if (r != SASL_OK) {
                fprintf(stderr, "librdkafka: sasl_client_init() failed: %s\n",
                        sasl_errstring(r, NULL, NULL));
                return -1;
        }

        return 0;
}


const struct rd_kafka_sasl_provider rd_kafka_sasl_cyrus_provider = {
    .name          = "Cyrus",
    .init          = rd_kafka_sasl_cyrus_init,
    .term          = rd_kafka_sasl_cyrus_term,
    .client_new    = rd_kafka_sasl_cyrus_client_new,
    .recv          = rd_kafka_sasl_cyrus_recv,
    .close         = rd_kafka_sasl_cyrus_close,
    .ready         = rd_kafka_sasl_cyrus_ready,
    .conf_validate = rd_kafka_sasl_cyrus_conf_validate};



/**
 * @name Unit tests
 */

#ifdef __linux__
/** Number of times SIGCHLD reached this process during the unit test. */
static volatile sig_atomic_t ut_sigchld_cnt;

static void ut_sigchld_handler(int sig) {
        ut_sigchld_cnt++;
}

/**
 * @brief Runs commands with rd_kafka_sasl_cyrus_kinit_run() and checks that
 *        each gives the wait status system() would give, and that none of
 *        them sends SIGCHLD to this process.
 */
static int ut_kinit_run_sends_no_sigchld(void) {
        char exit_0[]    = "exit 0";
        char exit_3[]    = "exit 3";
        char killed[]    = "kill -TERM $$";
        char not_a_cmd[] = "/nonexistent/kinit-for-unittest 2>/dev/null";
        int status;

        RD_UT_BEGIN();

        status = rd_kafka_sasl_cyrus_kinit_run(exit_0);
        RD_UT_ASSERT(status != -1 && WIFEXITED(status) &&
                         WEXITSTATUS(status) == 0,
                     "\"%s\": expected exit code 0, got status %d (%s)", exit_0,
                     status, rd_strerror(errno));

        status = rd_kafka_sasl_cyrus_kinit_run(exit_3);
        RD_UT_ASSERT(
            status != -1 && WIFEXITED(status) && WEXITSTATUS(status) == 3,
            "\"%s\": expected exit code 3, got status %d", exit_3, status);

        status = rd_kafka_sasl_cyrus_kinit_run(killed);
        RD_UT_ASSERT(status != -1 && WIFSIGNALED(status) &&
                         WTERMSIG(status) == SIGTERM,
                     "\"%s\": expected to be ended by signal %d, "
                     "got status %d",
                     killed, SIGTERM, status);

        status = rd_kafka_sasl_cyrus_kinit_run(not_a_cmd);
        RD_UT_ASSERT(
            status != -1 && WIFEXITED(status) && WEXITSTATUS(status) == 127,
            "\"%s\": expected exit code 127, got status %d", not_a_cmd, status);

        /* A SIGCHLD sent when a child exited has been delivered by now:
         * this thread does not block it, and the kernel delivers a pending
         * signal no later than this thread's next return from a system
         * call. A short sleep gives any other thread the same chance. */
        rd_usleep(100 * 1000, NULL);

        RD_UT_ASSERT(ut_sigchld_cnt == 0,
                     "the four commands sent SIGCHLD to this process %d "
                     "time(s); expected none",
                     (int)ut_sigchld_cnt);

        RD_UT_PASS();
}
#endif

/**
 * @brief Unit tests for running the kinit command.
 */
int unittest_sasl_cyrus(void) {
#ifdef __linux__
        struct sigaction sa;
        struct sigaction old_sa;
        sigset_t sigchld_set;
        sigset_t old_mask;
        int fails;

        /* The test counts SIGCHLD with a handler that adds one to
         * ut_sigchld_cnt each time it runs.
         *
         * Each thread has a signal mask: the signals it has blocked. A
         * signal sent to the process is given to a thread that has not
         * blocked it. If every thread has blocked it, the signal is not
         * lost but waits, pending, and no handler runs until some thread
         * unblocks it. librdkafka's own threads block every signal, and the
         * thread running this test might too. If so, a SIGCHLD from a faulty
         * kinit_run() would stay pending, the count would stay at 0, and the
         * test would pass although the fault was there.
         *
         * So this thread unblocks SIGCHLD for the length of the test: any
         * SIGCHLD the process receives can then be given to this thread,
         * and the handler runs and counts it. The handler and the mask are
         * put back as they were afterwards. */
        memset(&sa, 0, sizeof(sa));
        sa.sa_handler = ut_sigchld_handler;
        sigemptyset(&sa.sa_mask);
        ut_sigchld_cnt = 0;
        sigaction(SIGCHLD, &sa, &old_sa);

        sigemptyset(&sigchld_set);
        sigaddset(&sigchld_set, SIGCHLD);
        pthread_sigmask(SIG_UNBLOCK, &sigchld_set, &old_mask);

        fails = ut_kinit_run_sends_no_sigchld();

        pthread_sigmask(SIG_SETMASK, &old_mask, NULL);
        sigaction(SIGCHLD, &old_sa, NULL);

        return fails;
#else
        RD_UT_SKIP(
            "the kinit command is started without SIGCHLD only on Linux");
#endif
}
