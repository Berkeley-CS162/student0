#ifndef RAFT_UTILS_H
#define RAFT_UTILS_H

/*  Premade helpers for Raft (starter code).
    Implemented in utils.c.
    You should not need to modify but are free to.*/

#include "src/kv_raft/raft.h"
#include <stdbool.h>

/* encode_* return a heap-allocated JSON string; the caller frees it.
 * decode_* return false if the body is malformed. */

char *encode_request_vote_args(const request_vote_args_t *args);
bool decode_request_vote_args(const char *body, request_vote_args_t *out);

char *encode_request_vote_reply(const request_vote_reply_t *reply);
bool decode_request_vote_reply(const char *body, request_vote_reply_t *out);

char *encode_append_entries_args(const append_entries_args_t *args);
bool decode_append_entries_args(const char *body, append_entries_args_t *out);
void free_append_entries_args(append_entries_args_t *args);

char *encode_append_entries_reply(const append_entries_reply_t *reply);
bool decode_append_entries_reply(const char *body, append_entries_reply_t *out);

#endif
