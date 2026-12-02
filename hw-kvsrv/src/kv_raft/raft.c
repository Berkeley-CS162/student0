#include "src/kv_raft/raft.h"
#include "src/kv_raft/utils.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

/* Returns the current time in milliseconds. */
static int64_t now() {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

const char *state_str(state_t s) {
  switch (s) {
  case FOLLOWER:
    return "FOLL";
  case CANDIDATE:
    return "CAND";
  case LEADER:
    return "LEAD";
  }
  return "?";
}

/* Debug printing
   Run tests with RAFT_DEBUG=1 to enable.
   Prints: <ms> [S<server number> T<term> <FOLL|CAND|LEAD>] <message>
   Warning: call this with a lock held to maintain Raft consistency.
   Example: DPRINTF(r, "granted vote to S%d", args.candidateId);
   I would recommend making generous use out of this when debugging! */
#define DPRINTF(r, fmt, ...)                                                   \
  do {                                                                         \
    if (getenv("RAFT_DEBUG"))                                                  \
      fprintf(stderr, "%lld [S%d T%d %s] " fmt "\n", (long long)now(),         \
              (r)->me, (r)->currentTerm, state_str((r)->state),                \
              ##__VA_ARGS__);                                                  \
  } while (0)

/* Frees all logs */
void free_logs(raft_t *r) {
  for (int i = 0; i < r->logCount; i++) {
    free(r->logs[i].command);
  }
  free(r->logs);
}

/* gets log i from raft r */
log_t *get_log(raft_t *r, int i) {
  if (i < 0 || i >= r->logCount)
    return NULL;
  return &r->logs[i];
}

// Hint: Notice that these use realloc. Be aware of stale pointers.
/* Appends a new entry to the end of the log and returns it. */
log_t *log_append(raft_t *r, int term, const char *cmd) {
  r->logs = realloc(r->logs, sizeof(log_t) * (r->logCount + 1));
  log_t *e = &r->logs[r->logCount];
  e->term = term;
  e->index = r->logCount;
  e->command = strdup(cmd ? cmd : "");
  r->logCount++;
  return e;
}

/* Deletes the entry at index `from` and every entry after it. */
void log_truncate(raft_t *r, int from) {
  // Prevent clearing first
  if (from < 1)
    from = 1;
  if (from >= r->logCount)
    return;
  for (int i = from; i < r->logCount; i++)
    free(r->logs[i].command);
  r->logCount = from;
  r->logs = realloc(r->logs, sizeof(log_t) * r->logCount);
}

/* AppendEntries RPC body */
char *AppendEntries(raft_t *r, const char *body) {
  append_entries_args_t args;
  if (!decode_append_entries_args(body, &args))
    return strdup("{\"err\":\"ParseError\"}");
  // TODO: fill out the AppendEntries RPC
  free_append_entries_args(&args);
  return NULL;
}

/* RequestVote RPC body */
char *RequestVote(raft_t *r, const char *body) {
  request_vote_args_t args;
  if (!decode_request_vote_args(body, &args))
    return strdup("{\"err\":\"ParseError\"}");
  // TODO: fill out the RequestVote RPC
  return NULL;
}

/* Performs actions using a raft object after a timeout. */
void *raft_timeout(void *arg) {
  raft_t *r = (raft_t *)arg;
  // Random between 0 and 100 inclusive
  // Hint: this should change
  uint32_t timeout = rand() % 101;
  while (1) {
    // Sleeps for 100ms
    usleep(100 * 1000);
    /* TODO: implement the main Raft timeout loop */
    /* Hint: You may want to consider how to
     * asynchronously send and wait for RPCs.
     * (pthread_detach may be useful!) */
  }
  return NULL;
}

raft_t *raft_new(int me, rpc_client_t **peers, int n_peers, persister_t *p) {
  raft_t *r = calloc(1, sizeof(raft_t));
  r->me = me;
  r->n_peers = n_peers;
  r->peers = peers;
  r->persister = p;
  r->dying = false;
  r->logCount = 1;
  r->logs = calloc(1, sizeof(log_t));
  srand(now() + me); // random number generator

  /* TODO: initialize the rest of Raft state and start background threads. */

  return r;
}

void raft_free(raft_t *r) { /* TODO: free Raft state. */ }

void raft_get_state(raft_t *r, uint64_t *term, bool *is_leader) {
  /* TODO: return current term and leadership state. */
  *term = 0;
  *is_leader = false;
}

int raft_submit(raft_t *r, const char *cmd, uint64_t *term, bool *is_leader) {
  /* TODO: append cmd if leader and return its 1-based index. */
  *term = 0;
  *is_leader = false;
  return 0;
}

char *raft_get_committed(raft_t *r, int index) {
  /* TODO: return a copy of the committed command at index. */
  return NULL;
}

char *raft_dispatch(void *ctx, const char *method, const char *body,
                    int client_id) {
  raft_t *r = (raft_t *)ctx;

  char *result = NULL;
  if (strcmp(method, "request_vote") == 0) {
    result = RequestVote(r, body);
  } else if (strcmp(method, "append_entries") == 0) {
    result = AppendEntries(r, body);
  } else {
    result = strdup("{\"err\":\"UnknownMethod\"}");
  }

  return result;
}
