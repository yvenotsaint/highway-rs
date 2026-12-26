/*
 * A stand-in for the CGate library, for tests only. It has the functions that hw-cgate
 * loads and plays a script instead of talking to an exchange.
 *
 * The settings of cg_env_open are "script=PATH;log=PATH". Each cg_conn_process plays the
 * script's next lines; the test may append lines while the program runs. Every call that
 * matters is written to the log, and so is every breach of the calling rules ("BREACH ...").
 *
 *   scheme STREAM TABLES            then for each table:
 *   table NAME SIZE FIELDS          then for each field:
 *   field NAME TYPE OFFSET SIZE
 *   open STREAM                     let the pending open succeed
 *   msg STREAM KIND HEX             a message; HEX is its data, "-" for none
 *   row STREAM TABLE REV HEX HEX    a row; the NULL marks, then the data
 *   state STREAM TEXT               the replication state to report on close
 *   fail STREAM                     the listener goes into the error state
 *   drop                            the connection is lost
 *   refuse N                        the next N opens of a connection fail later
 *   mark TEXT                       only written to the log; ends the call
 */
#define _DEFAULT_SOURCE
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

enum { OK = 0, INTERNAL = 0x20000, BAD_ARGUMENT, TIMED_OUT = 0x20003, WRONG_STATE = 0x20005 };
enum { CLOSED, ERROR, OPENING, ACTIVE };
enum { MAX_LISTENERS = 16, MAX_LINE = 1 << 16, LINES_PER_CALL = 200 };

struct field {
    struct field *next;
    uint32_t id;
    char *name, *description, *type;
    size_t size, offset;
};
struct table {
    struct table *next;
    size_t size, field_count;
    struct field *fields;
    uint32_t id;
    char *name;
};
struct scheme {
    uint32_t type, features;
    size_t table_count;
    struct table *tables;
};
struct message {
    uint32_t type;
    size_t size;
    void *data;
    int64_t owner;
};
struct row {
    struct message message;
    size_t table_index;
    uint32_t table_id;
    const char *table_name;
    int64_t revision;
    size_t null_count;
    uint8_t *nulls;
    uint64_t user;
};
struct connection {
    uint32_t state;
    int listeners;
};
typedef uint32_t callback_t(struct connection *, void *, struct message *, void *);
struct listener {
    struct connection *connection;
    uint32_t state;
    char stream[64];
    callback_t *callback;
    void *context;
};
struct stream {
    char name[64];
    struct scheme *scheme;
    char replication_state[256];
};

static FILE *script, *log_file;
static pthread_t owner;
static struct listener *listeners[MAX_LISTENERS];
static struct stream streams[MAX_LISTENERS];
static struct scheme *building;
static struct table **next_table;
static struct field **next_field;
static int environments, connections, refusals, in_callback;

static void note(const char *what, const char *detail) {
    if (log_file) {
        fprintf(log_file, "%s %s\n", what, detail);
        fflush(log_file);
    }
}

static void enter(const char *function) {
    if (!pthread_equal(owner, pthread_self())) note("BREACH other thread in", function);
    if (in_callback) note("BREACH call from a callback:", function);
}

static struct stream *stream(const char *name) {
    for (int i = 0; i < MAX_LISTENERS; i++) {
        if (!streams[i].name[0]) snprintf(streams[i].name, sizeof streams[i].name, "%s", name);
        if (!strcmp(streams[i].name, name)) return &streams[i];
    }
    abort();
}

static struct listener *find(const char *name) {
    for (int i = 0; i < MAX_LISTENERS; i++)
        if (listeners[i] && !strcmp(listeners[i]->stream, name)) return listeners[i];
    return NULL;
}

/* The buffers are exactly as long as the data and are gone after the callback, so that
 * reading beyond or keeping them shows. */
static void *unhex(const char *hex, size_t *size) {
    *size = strcmp(hex, "-") ? strlen(hex) / 2 : 0;
    uint8_t *bytes = malloc(*size ? *size : 1);
    for (size_t i = 0; i < *size; i++) {
        unsigned value;
        if (sscanf(hex + 2 * i, "%2x", &value) != 1) abort();
        bytes[i] = (uint8_t)value;
    }
    return bytes;
}

static void discard(void *bytes, size_t size) {
    memset(bytes, 0xDD, size);
    free(bytes);
}

static void deliver(struct listener *l, struct message *message) {
    in_callback++;
    uint32_t code = l->callback(l->connection, l, message, l->context);
    in_callback--;
    if (code != OK) l->state = ERROR;
}

static void send_message(struct listener *l, uint32_t type, const char *hex) {
    struct message message = {.type = type};
    message.data = unhex(hex, &message.size);
    deliver(l, &message);
    discard(message.data, message.size);
}

static void send_close(struct listener *l, const char *reason, uint32_t state) {
    char *text = stream(l->stream)->replication_state;
    if (text[0]) {
        struct message message = {.type = 0x1115, .size = strlen(text) + 1, .data = text};
        deliver(l, &message);
        text[0] = 0;
    }
    send_message(l, 0x101, reason);
    l->state = state;
}

static void build(char **word) {
    if (!strcmp(word[0], "scheme")) {
        building = calloc(1, sizeof *building);
        building->type = 1;
        building->table_count = strtoul(word[2], NULL, 10);
        next_table = &building->tables;
        /* An open listener keeps the old one. */
        stream(word[1])->scheme = building;
    } else if (!strcmp(word[0], "table")) {
        struct table *table = calloc(1, sizeof *table);
        table->name = strdup(word[1]);
        table->size = strtoul(word[2], NULL, 10);
        table->field_count = strtoul(word[3], NULL, 10);
        *next_table = table;
        next_table = &table->next;
        next_field = &table->fields;
    } else {
        struct field *field = calloc(1, sizeof *field);
        field->name = strdup(word[1]);
        field->type = strdup(word[2]);
        field->offset = strtoul(word[3], NULL, 10);
        field->size = strtoul(word[4], NULL, 10);
        *next_field = field;
        next_field = &field->next;
    }
}

static void play_row(struct listener *l, char **word) {
    struct row row = {.message.type = 0x120, .table_name = "unused"};
    row.table_index = strtoul(word[2], NULL, 10);
    row.revision = strtoll(word[3], NULL, 10);
    row.nulls = unhex(word[4], &row.null_count);
    row.message.data = unhex(word[5], &row.message.size);
    deliver(l, &row.message);
    discard(row.nulls, row.null_count);
    discard(row.message.data, row.message.size);
}

static void lose(struct connection *connection) {
    connection->state = ERROR;
    for (int i = 0; i < MAX_LISTENERS; i++)
        if (listeners[i] && listeners[i]->state == ACTIVE) send_close(listeners[i], "02000000", ERROR);
}

static void play(struct connection *connection, char *line) {
    char *word[6] = {"", "", "", "", "", ""};
    int count = 0;
    for (char *w = strtok(line, " \n"); w && count < 6; w = strtok(NULL, " \n")) word[count++] = w;
    if (!strcmp(word[0], "scheme") || !strcmp(word[0], "table") || !strcmp(word[0], "field")) {
        build(word);
    } else if (!strcmp(word[0], "state")) {
        snprintf(stream(word[1])->replication_state, 256, "%s", word[2]);
    } else if (!strcmp(word[0], "refuse")) {
        refusals = atoi(word[1]);
    } else if (!strcmp(word[0], "mark")) {
        note("mark", word[1]);
    } else if (!strcmp(word[0], "drop")) {
        lose(connection);
        note("dropped", "");
    } else {
        struct listener *l = find(word[1]);
        uint32_t needed = strcmp(word[0], "open") ? ACTIVE : OPENING;
        if (!l || l->state != needed) {
            note("UNDELIVERED", word[0]);
        } else if (!strcmp(word[0], "open")) {
            l->state = ACTIVE;
            send_message(l, 0x100, "-");
        } else if (!strcmp(word[0], "fail")) {
            l->state = ERROR;
        } else if (!strcmp(word[0], "row")) {
            play_row(l, word);
        } else {
            send_message(l, (uint32_t)strtoul(word[2], NULL, 16), word[3]);
        }
    }
}

uint32_t cg_env_open(const char *settings) {
    if (environments++) note("BREACH second", "environment");
    char *copy = strdup(settings);
    for (char *part = strtok(copy, ";"); part; part = strtok(NULL, ";")) {
        if (!strncmp(part, "script=", 7)) script = fopen(part + 7, "r");
        if (!strncmp(part, "log=", 4)) log_file = fopen(part + 4, "a");
    }
    free(copy);
    owner = pthread_self();
    note("env_open", settings);
    if (script) return OK;
    environments--;
    return BAD_ARGUMENT;
}

uint32_t cg_env_close(void) {
    enter("cg_env_close");
    if (connections) note("BREACH environment closed before", "its connections");
    note("env_close", "");
    environments--;
    return OK;
}

uint32_t cg_conn_new(const char *settings, struct connection **out) {
    enter("cg_conn_new");
    note("conn_new", settings);
    *out = calloc(1, sizeof **out);
    connections++;
    return OK;
}

uint32_t cg_conn_open(struct connection *connection, const char *settings) {
    enter("cg_conn_open");
    (void)settings;
    if (connection->state != CLOSED) return WRONG_STATE;
    connection->state = OPENING;
    return OK;
}

uint32_t cg_conn_close(struct connection *connection) {
    enter("cg_conn_close");
    if (connection->state == CLOSED) return WRONG_STATE;
    connection->state = CLOSED;
    return OK;
}

uint32_t cg_conn_destroy(struct connection *connection) {
    enter("cg_conn_destroy");
    if (connection->listeners) note("BREACH connection destroyed before", "its listeners");
    note("conn_destroy", "");
    connections--;
    free(connection);
    return OK;
}

uint32_t cg_conn_getstate(struct connection *connection, uint32_t *out) {
    enter("cg_conn_getstate");
    *out = connection->state;
    return OK;
}

uint32_t cg_conn_process(struct connection *connection, uint32_t timeout, void *reserved) {
    static char line[MAX_LINE];
    enter("cg_conn_process");
    if (reserved) note("BREACH reserved argument of", "cg_conn_process");
    if (connection->state == OPENING) {
        connection->state = refusals > 0 ? ERROR : ACTIVE;
        if (refusals > 0) refusals--;
        return OK;
    }
    if (connection->state != ACTIVE) return INTERNAL;
    int played = 0;
    while (played < LINES_PER_CALL && connection->state == ACTIVE) {
        long start = ftell(script);
        if (!fgets(line, sizeof line, script) || !strchr(line, '\n')) {
            /* The rest of this line may still come. */
            clearerr(script);
            fseek(script, start, SEEK_SET);
            break;
        }
        /* A mark ends the call, so the next one shows that the program has dealt with it. */
        int is_mark = !strncmp(line, "mark ", 5);
        play(connection, line);
        played++;
        if (is_mark) break;
    }
    if (played) return OK;
    usleep((timeout < 2 ? timeout : 2) * 1000);
    return TIMED_OUT;
}

uint32_t cg_lsn_new(struct connection *connection, const char *settings, callback_t *callback,
                    void *context, struct listener **out) {
    enter("cg_lsn_new");
    note("lsn_new", settings);
    if (strncmp(settings, "p2repl://", 9)) return BAD_ARGUMENT;
    struct listener *l = calloc(1, sizeof *l);
    size_t length = strcspn(settings + 9, ";");
    snprintf(l->stream, sizeof l->stream, "%.*s", (int)length, settings + 9);
    l->connection = connection;
    l->callback = callback;
    l->context = context;
    connection->listeners++;
    for (int i = 0; i < MAX_LISTENERS; i++) {
        if (!listeners[i]) {
            listeners[i] = l;
            break;
        }
    }
    *out = l;
    return OK;
}

uint32_t cg_lsn_open(struct listener *l, const char *settings) {
    char text[512];
    enter("cg_lsn_open");
    if (l->state != CLOSED || l->connection->state != ACTIVE) return WRONG_STATE;
    l->state = OPENING;
    snprintf(text, sizeof text, "%s %s", l->stream, settings);
    note("lsn_open", text);
    return OK;
}

uint32_t cg_lsn_close(struct listener *l) {
    enter("cg_lsn_close");
    if (l->state == CLOSED) return WRONG_STATE;
    if (l->state == ACTIVE) send_close(l, "01000000", CLOSED);
    l->state = CLOSED;
    note("lsn_close", l->stream);
    return OK;
}

uint32_t cg_lsn_destroy(struct listener *l) {
    enter("cg_lsn_destroy");
    if (l->state != CLOSED) note("BREACH destroyed while open:", l->stream);
    l->connection->listeners--;
    for (int i = 0; i < MAX_LISTENERS; i++)
        if (listeners[i] == l) listeners[i] = NULL;
    memset(l, 0xDD, sizeof *l);
    free(l);
    return OK;
}

uint32_t cg_lsn_getstate(struct listener *l, uint32_t *out) {
    enter("cg_lsn_getstate");
    *out = l->state;
    return OK;
}

uint32_t cg_lsn_getscheme(struct listener *l, struct scheme **out) {
    if (l->state != ACTIVE) return WRONG_STATE;
    *out = stream(l->stream)->scheme;
    return *out ? OK : INTERNAL;
}

/* A made-up packing: the mantissa in 8 bytes, then the scale. */
uint32_t cg_bcd_get(const void *bytes, int64_t *mantissa, int8_t *scale) {
    memcpy(mantissa, bytes, 8);
    memcpy(scale, (const char *)bytes + 8, 1);
    return OK;
}
