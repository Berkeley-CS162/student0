#ifndef RAFT_H
#define RAFT_H

#include "lib/persister.h"
#include "lib/rpc.h"
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>

typedef enum { FOLLOWER, LEADER, CANDIDATE } state_t;

typedef struct log {
  char *command;
  int term;
  int index;
} log_t;

// TODO: make sure to look at utils.c after editing the structures below

typedef struct raft {
  int me;
  int n_peers;
  rpc_client_t **peers;
  persister_t *persister;
  state_t state;
  bool dying;
  /* Persistent state */
  log_t *logs;
  int logCount;

  // TODO: more persistent state

  /* TODO: Volatile state */

  /* TODO: Volatile leader state */

  // Feel free to add additional fields
} raft_t;

typedef struct request_vote_args {
  int term;
  int candidateId;
  // TODO: more args?
} request_vote_args_t;

typedef struct request_vote_reply {
  int term;
  bool voteGranted;
} request_vote_reply_t;

typedef struct append_entries_args {
  int term;
  int leaderId;
  log_t *entries;
  int n_entries;
  // TODO: more args?
} append_entries_args_t;

typedef struct append_entries_reply {
  // TODO: args
} append_entries_reply_t;

/* Create a Raft peer. */
raft_t *raft_new(int me, rpc_client_t **peers, int n_peers, persister_t *p);
void raft_free(raft_t *r);

/* Return (term, is_leader). */
void raft_get_state(raft_t *r, uint64_t *term, bool *is_leader);

/* Submit a command. */
int raft_submit(raft_t *r, const char *cmd, uint64_t *term, bool *is_leader);

/* Return a committed command. */
char *raft_get_committed(raft_t *r, int index);

char *raft_dispatch(void *ctx, const char *method, const char *body,
                    int client_id);

#endif
