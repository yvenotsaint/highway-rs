#ifndef HIGHWAY_RS_H
#define HIGHWAY_RS_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct HwClientHandle HwClientHandle;

typedef void (*HwKvCallback)(
    void *user_data,
    uint32_t inst_id,
    uint64_t seq,
    uint16_t key_id,
    int64_t value
);

int32_t hw_lookup_key(const char *name);
HwClientHandle *hw_connect(const char *addr, const char *token, const char *client_name);
void hw_disconnect(HwClientHandle *handle);
int32_t hw_subscribe(
    HwClientHandle *handle,
    const char *pattern,
    uint64_t mask_lo,
    uint64_t mask_hi,
    uint32_t throttle_ms
);
int32_t hw_poll_next(HwClientHandle *handle, HwKvCallback cb, void *user_data);
int32_t hw_get_book_field(
    HwClientHandle *handle,
    const char *path,
    const char *field,
    int64_t *out_val
);

#ifdef __cplusplus
}
#endif

#endif /* HIGHWAY_RS_H */
