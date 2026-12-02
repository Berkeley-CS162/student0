/* Premade helpers for Raft (starter code). See utils.h.
 * Currently: JSON encoding/decoding for the RPC structs in raft.h.
 * Students should not need to modify this file. */

#include "src/kv_raft/utils.h"
#include "lib/cjson/cJSON.h"
#include <stdlib.h>
#include <string.h>

// Reads an integer field; returns false if it is missing or not a number.
static bool get_int(const cJSON *j, const char *key, int *out) {
  const cJSON *item = cJSON_GetObjectItemCaseSensitive(j, key);
  if (!cJSON_IsNumber(item))
    return false;
  *out = item->valueint;
  return true;
}

// Reads a boolean field; returns false if it is missing or not a bool.
static bool get_bool(const cJSON *j, const char *key, bool *out) {
  const cJSON *item = cJSON_GetObjectItemCaseSensitive(j, key);
  if (!cJSON_IsBool(item))
    return false;
  *out = cJSON_IsTrue(item);
  return true;
}

// Serializes j to a heap string and deletes j.
static char *print_and_delete(cJSON *j) {
  char *s = cJSON_PrintUnformatted(j);
  cJSON_Delete(j);
  return s;
}

char *encode_request_vote_args(const request_vote_args_t *args) {
  cJSON *j = cJSON_CreateObject();
  cJSON_AddNumberToObject(j, "term", args->term);
  cJSON_AddNumberToObject(j, "candidateId", args->candidateId);
  // TODO: add any new terms here
  return print_and_delete(j);
}

bool decode_request_vote_args(const char *body, request_vote_args_t *out) {
  cJSON *j = cJSON_Parse(body);
  if (!j)
    return false;

  // TODO: more args?
  bool ok = get_int(j, "term", &out->term) &&
            get_int(j, "candidateId", &out->candidateId);
  cJSON_Delete(j);
  return ok;
}

char *encode_request_vote_reply(const request_vote_reply_t *reply) {
  cJSON *j = cJSON_CreateObject();
  cJSON_AddNumberToObject(j, "term", reply->term);
  cJSON_AddBoolToObject(j, "voteGranted", reply->voteGranted);
  return print_and_delete(j);
}

bool decode_request_vote_reply(const char *body, request_vote_reply_t *out) {
  cJSON *j = cJSON_Parse(body);
  if (!j)
    return false;
  bool ok = get_int(j, "term", &out->term) &&
            get_bool(j, "voteGranted", &out->voteGranted);
  cJSON_Delete(j);
  return ok;
}

char *encode_append_entries_args(const append_entries_args_t *args) {
  cJSON *j = cJSON_CreateObject();
  cJSON_AddNumberToObject(j, "term", args->term);
  cJSON_AddNumberToObject(j, "leaderId", args->leaderId);
  // TODO: more args?

  cJSON *entries = cJSON_AddArrayToObject(j, "entries");
  for (int i = 0; i < args->n_entries; i++) {
    const log_t *e = &args->entries[i];
    cJSON *item = cJSON_CreateObject();
    cJSON_AddStringToObject(item, "command", e->command ? e->command : "");
    cJSON_AddNumberToObject(item, "term", e->term);
    cJSON_AddNumberToObject(item, "index", e->index);
    cJSON_AddItemToArray(entries, item);
  }
  return print_and_delete(j);
}

bool decode_append_entries_args(const char *body, append_entries_args_t *out) {
  memset(out, 0, sizeof(*out));
  cJSON *j = cJSON_Parse(body);
  if (!j)
    return false;

  const cJSON *entries = cJSON_GetObjectItemCaseSensitive(j, "entries");
  // TODO: decode more args below?
  bool ok = get_int(j, "term", &out->term) &&
            get_int(j, "leaderId", &out->leaderId) && cJSON_IsArray(entries);

  int n = ok ? cJSON_GetArraySize(entries) : 0;
  if (n > 0) {
    out->entries = calloc(n, sizeof(log_t));
    for (int i = 0; i < n && ok; i++) {
      const cJSON *item = cJSON_GetArrayItem(entries, i);
      const cJSON *cmd = cJSON_GetObjectItemCaseSensitive(item, "command");
      log_t *e = &out->entries[i];
      ok = cJSON_IsString(cmd) && get_int(item, "term", &e->term) &&
           get_int(item, "index", &e->index);
      if (ok) {
        e->command = strdup(cmd->valuestring);
        out->n_entries = i + 1;
      }
    }
  }

  cJSON_Delete(j);
  if (!ok)
    free_append_entries_args(out);
  return ok;
}

void free_append_entries_args(append_entries_args_t *args) {
  for (int i = 0; i < args->n_entries; i++)
    free(args->entries[i].command);
  free(args->entries);
  args->entries = NULL;
  args->n_entries = 0;
}

char *encode_append_entries_reply(const append_entries_reply_t *reply) {
  cJSON *j = cJSON_CreateObject();
  // TODO: args
  return print_and_delete(j);
}

bool decode_append_entries_reply(const char *body,
                                 append_entries_reply_t *out) {
  cJSON *j = cJSON_Parse(body);
  if (!j)
    return false;
  bool ok = true // TODO: look above for how to do this
      ;
  cJSON_Delete(j);
  return ok;
}
