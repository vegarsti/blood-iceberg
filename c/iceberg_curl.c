#include <curl/curl.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <time.h>

#define BI_MAX_BATCHES 16
#define BI_MAX_GET_SLOTS 128
#define BI_MAX_ERROR_LEN 4096
#define BI_S3_MAX_ATTEMPTS 3

static _Thread_local char g_last_error[BI_MAX_ERROR_LEN];
static pthread_once_t g_curl_once = PTHREAD_ONCE_INIT;
static pthread_mutex_t g_get_mutex = PTHREAD_MUTEX_INITIALIZER;

static void init_curl_once(void) {
    curl_global_init(CURL_GLOBAL_DEFAULT);
}

static void ensure_curl(void) {
    pthread_once(&g_curl_once, init_curl_once);
}

static void set_error(const char *msg) {
    if (!msg) {
        g_last_error[0] = '\0';
        return;
    }
    size_t n = strlen(msg);
    if (n >= BI_MAX_ERROR_LEN) n = BI_MAX_ERROR_LEN - 1;
    memcpy(g_last_error, msg, n);
    g_last_error[n] = '\0';
}

static char *dup_cstr(const uint8_t *ptr, size_t len) {
    char *s = (char *)malloc(len + 1);
    if (!s) {
        set_error("out of memory");
        return NULL;
    }
    if (len > 0 && ptr) memcpy(s, ptr, len);
    s[len] = '\0';
    return s;
}

static int64_t unix_time_ms(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_REALTIME, &ts) != 0) return 0;
    return (int64_t)ts.tv_sec * 1000LL + (int64_t)(ts.tv_nsec / 1000000LL);
}

static void sleep_ms(int64_t ms) {
    if (ms <= 0) return;
    struct timespec req;
    req.tv_sec = (time_t)(ms / 1000);
    req.tv_nsec = (long)((ms % 1000) * 1000000LL);
    nanosleep(&req, NULL);
}

int64_t bi_last_error(uint8_t *out_ptr, size_t out_cap) {
    size_t n = strlen(g_last_error);
    if (out_cap == 0 || !out_ptr) return (int64_t)n;
    size_t copy = n < out_cap ? n : out_cap;
    memcpy(out_ptr, g_last_error, copy);
    return (int64_t)copy;
}

typedef struct {
    uint8_t *buf;
    size_t cap;
    size_t len;
    size_t total;
} CurlBuf;

static size_t curl_write_cb(char *ptr, size_t size, size_t nmemb, void *userdata) {
    CurlBuf *cb = (CurlBuf *)userdata;
    size_t bytes = size * nmemb;
    cb->total += bytes;
    if (cb->buf && cb->len < cb->cap) {
        size_t take = cb->cap - cb->len;
        if (bytes < take) take = bytes;
        memcpy(cb->buf + cb->len, ptr, take);
        cb->len += take;
    }
    return bytes;
}

typedef struct {
    uint8_t *buf;
    size_t len;
    size_t cap;
    int oom;
} DynCurlBuf;

static size_t curl_write_dyn_cb(char *ptr, size_t size, size_t nmemb, void *userdata) {
    DynCurlBuf *db = (DynCurlBuf *)userdata;
    size_t bytes = size * nmemb;
    if (bytes == 0 || db->oom) return 0;
    if (db->len + bytes > db->cap) {
        size_t new_cap = db->cap == 0 ? 65536 : db->cap;
        while (new_cap < db->len + bytes) {
            if (new_cap > ((size_t)1 << 30)) {
                db->oom = 1;
                return 0;
            }
            new_cap *= 2;
        }
        uint8_t *next = (uint8_t *)realloc(db->buf, new_cap);
        if (!next) {
            db->oom = 1;
            return 0;
        }
        db->buf = next;
        db->cap = new_cap;
    }
    memcpy(db->buf + db->len, ptr, bytes);
    db->len += bytes;
    return bytes;
}

int32_t bi_http_get(
    const uint8_t *url_ptr, size_t url_len,
    const uint8_t *bearer_ptr, size_t bearer_len,
    const uint8_t *extra_hdr_ptr, size_t extra_hdr_len,
    uint8_t *out_body, size_t out_cap,
    int64_t *out_written
) {
    ensure_curl();
    char *url = dup_cstr(url_ptr, url_len);
    if (!url) return -1;

    CURL *curl = curl_easy_init();
    if (!curl) {
        free(url);
        set_error("curl_easy_init failed");
        return -1;
    }

    struct curl_slist *headers = NULL;
    headers = curl_slist_append(headers, "User-Agent: blood-iceberg/0.1");
    if (bearer_len > 0 && bearer_ptr) {
        char *tok = dup_cstr(bearer_ptr, bearer_len);
        if (tok) {
            size_t hlen = bearer_len + 32;
            char *hdr = (char *)malloc(hlen);
            if (hdr) {
                snprintf(hdr, hlen, "Authorization: Bearer %s", tok);
                headers = curl_slist_append(headers, hdr);
                memset(hdr, 0, hlen);
                free(hdr);
            }
            memset(tok, 0, bearer_len);
            free(tok);
        }
    }
    if (extra_hdr_len > 0 && extra_hdr_ptr) {
        char *eh = dup_cstr(extra_hdr_ptr, extra_hdr_len);
        if (eh) {
            headers = curl_slist_append(headers, eh);
            free(eh);
        }
    }

    CurlBuf body = { out_body, out_cap, 0, 0 };
    curl_easy_setopt(curl, CURLOPT_URL, url);
    curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, curl_write_cb);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &body);
    curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT, 15L);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 60L);
    curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);

    CURLcode res = curl_easy_perform(curl);
    long status = -1;
    if (res != CURLE_OK) {
        set_error(curl_easy_strerror(res));
    } else {
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &status);
    }
    if (out_written) {
        *out_written = (body.total > out_cap) ? -(int64_t)body.total : (int64_t)body.len;
    }

    if (headers) curl_slist_free_all(headers);
    curl_easy_cleanup(curl);
    free(url);
    return (int32_t)status;
}

typedef struct {
    int used;
    uint8_t *buf;
    size_t len;
} GetSlot;

static GetSlot g_get_slots[BI_MAX_GET_SLOTS];

int64_t bi_s3_get_alloc(
    const uint8_t *url_ptr, size_t url_len,
    const uint8_t *ak_ptr, size_t ak_len,
    const uint8_t *sk_ptr, size_t sk_len,
    const uint8_t *st_ptr, size_t st_len,
    const uint8_t *region_ptr, size_t region_len,
    int32_t *out_http_status,
    int64_t *out_size
) {
    ensure_curl();
    if (out_http_status) *out_http_status = -1;
    if (out_size) *out_size = 0;

    char *url = dup_cstr(url_ptr, url_len);
    char *ak = dup_cstr(ak_ptr, ak_len);
    char *sk = dup_cstr(sk_ptr, sk_len);
    char *region = (region_len > 0 && region_ptr)
        ? dup_cstr(region_ptr, region_len)
        : dup_cstr((const uint8_t *)"auto", 4);
    if (!url || !ak || !sk || !region) {
        free(url); free(ak); free(sk); free(region);
        return -1;
    }

    size_t up_len = ak_len + sk_len + 2;
    char *userpwd = (char *)malloc(up_len);
    if (!userpwd) {
        free(url); free(ak); free(sk); free(region);
        set_error("out of memory");
        return -1;
    }
    snprintf(userpwd, up_len, "%s:%s", ak, sk);

    char sigv4_cfg[128];
    snprintf(sigv4_cfg, sizeof(sigv4_cfg), "aws:amz:%s:s3", region);

    struct curl_slist *headers = NULL;
    headers = curl_slist_append(headers, "User-Agent: blood-iceberg/0.1");
    if (st_len > 0 && st_ptr) {
        char *stok = dup_cstr(st_ptr, st_len);
        if (stok) {
            size_t hlen = st_len + 32;
            char *hdr = (char *)malloc(hlen);
            if (hdr) {
                snprintf(hdr, hlen, "x-amz-security-token: %s", stok);
                headers = curl_slist_append(headers, hdr);
                memset(hdr, 0, hlen);
                free(hdr);
            }
            memset(stok, 0, st_len);
            free(stok);
        }
    }

    DynCurlBuf body = { NULL, 0, 0, 0 };
    long status = -1;
    for (int attempt = 1; attempt <= BI_S3_MAX_ATTEMPTS; attempt++) {
        body.len = 0;
        body.oom = 0;
        CURL *curl = curl_easy_init();
        if (!curl) {
            set_error("curl_easy_init failed");
            status = -1;
            break;
        }
        curl_easy_setopt(curl, CURLOPT_URL, url);
        curl_easy_setopt(curl, CURLOPT_AWS_SIGV4, sigv4_cfg);
        curl_easy_setopt(curl, CURLOPT_USERPWD, userpwd);
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, curl_write_dyn_cb);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &body);
        curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT, 15L);
        curl_easy_setopt(curl, CURLOPT_TIMEOUT, 300L);
        curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);

        CURLcode res = curl_easy_perform(curl);
        status = -1;
        if (res != CURLE_OK) {
            set_error(body.oom ? "s3 get out of memory" : curl_easy_strerror(res));
        } else {
            curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &status);
        }
        curl_easy_cleanup(curl);

        if (status >= 200 && status < 300) break;
        if (attempt < BI_S3_MAX_ATTEMPTS && (status < 0 || status == 429 || status >= 500)) {
            sleep_ms((int64_t)attempt * 500);
            continue;
        }
        break;
    }

    if (headers) curl_slist_free_all(headers);
    memset(userpwd, 0, up_len);
    free(userpwd);
    memset(sk, 0, sk_len);
    free(url); free(ak); free(sk); free(region);

    if (out_http_status) *out_http_status = (int32_t)status;
    if (status < 200 || status >= 300) {
        if (body.buf && body.len > 0) {
            char err_snip[512];
            size_t sn = body.len < 511 ? body.len : 511;
            memcpy(err_snip, body.buf, sn);
            err_snip[sn] = '\0';
            set_error(err_snip);
        }
        free(body.buf);
        return -1;
    }

    pthread_mutex_lock(&g_get_mutex);
    int slot = -1;
    for (int i = 0; i < BI_MAX_GET_SLOTS; i++) {
        if (!g_get_slots[i].used) {
            slot = i;
            g_get_slots[i].used = 1;
            g_get_slots[i].buf = body.buf;
            g_get_slots[i].len = body.len;
            break;
        }
    }
    pthread_mutex_unlock(&g_get_mutex);

    if (slot < 0) {
        free(body.buf);
        set_error("too many active S3 GET buffers");
        return -1;
    }
    if (out_size) *out_size = (int64_t)body.len;
    return (int64_t)(slot + 1);
}

int64_t bi_s3_get_copy_and_free(int64_t handle_id, uint8_t *out_buf, size_t out_cap) {
    if (handle_id <= 0 || handle_id > BI_MAX_GET_SLOTS) return -1;
    pthread_mutex_lock(&g_get_mutex);
    GetSlot *s = &g_get_slots[handle_id - 1];
    if (!s->used) {
        pthread_mutex_unlock(&g_get_mutex);
        return -1;
    }
    uint8_t *buf = s->buf;
    size_t len = s->len;
    s->buf = NULL;
    s->len = 0;
    s->used = 0;
    pthread_mutex_unlock(&g_get_mutex);

    size_t copy = len < out_cap ? len : out_cap;
    if (copy > 0 && out_buf && buf) memcpy(out_buf, buf, copy);
    free(buf);
    return (int64_t)copy;
}

typedef struct {
    char *url;
    char *userpwd;
    size_t userpwd_len;
    char sigv4_cfg[128];
    char *session_token;
    int32_t status;
    DynCurlBuf body;
    int attempts;
    int64_t next_retry_ms;
    int done;
    CURL *easy;
    struct curl_slist *headers;
} S3GetBatchItem;

typedef struct {
    int used;
    int max_concurrency;
    S3GetBatchItem *items;
    size_t len;
    size_t cap;
} S3GetBatch;

static S3GetBatch g_get_batches[BI_MAX_BATCHES];

static void cleanup_get_item(S3GetBatchItem *it) {
    if (it->easy) {
        curl_easy_cleanup(it->easy);
        it->easy = NULL;
    }
    if (it->headers) {
        curl_slist_free_all(it->headers);
        it->headers = NULL;
    }
}

static int start_get_item(CURLM *multi, S3GetBatchItem *it) {
    CURL *easy = curl_easy_init();
    if (!easy) {
        it->status = -1;
        it->done = 1;
        return 0;
    }
    struct curl_slist *headers = NULL;
    headers = curl_slist_append(headers, "User-Agent: blood-iceberg/0.1");
    if (it->session_token && it->session_token[0] != '\0') {
        size_t hlen = strlen(it->session_token) + 32;
        char *hdr = (char *)malloc(hlen);
        if (hdr) {
            snprintf(hdr, hlen, "x-amz-security-token: %s", it->session_token);
            headers = curl_slist_append(headers, hdr);
            free(hdr);
        }
    }
    it->body.len = 0;
    it->body.oom = 0;
    it->headers = headers;
    it->easy = easy;
    it->attempts += 1;

    curl_easy_setopt(easy, CURLOPT_URL, it->url);
    curl_easy_setopt(easy, CURLOPT_AWS_SIGV4, it->sigv4_cfg);
    curl_easy_setopt(easy, CURLOPT_USERPWD, it->userpwd);
    curl_easy_setopt(easy, CURLOPT_HTTPHEADER, headers);
    curl_easy_setopt(easy, CURLOPT_WRITEFUNCTION, curl_write_dyn_cb);
    curl_easy_setopt(easy, CURLOPT_WRITEDATA, &it->body);
    curl_easy_setopt(easy, CURLOPT_PRIVATE, it);
    curl_easy_setopt(easy, CURLOPT_CONNECTTIMEOUT, 15L);
    curl_easy_setopt(easy, CURLOPT_TIMEOUT, 300L);
    curl_easy_setopt(easy, CURLOPT_NOSIGNAL, 1L);

    curl_multi_add_handle(multi, easy);
    return 1;
}

int64_t bi_s3_get_batch_new(int32_t max_concurrency) {
    ensure_curl();
    int slot = -1;
    for (int i = 0; i < BI_MAX_BATCHES; i++) {
        if (!g_get_batches[i].used) { slot = i; break; }
    }
    if (slot < 0) { set_error("too many active S3 GET batches"); return 0; }
    int conc = max_concurrency < 1 ? 1 : (max_concurrency > 64 ? 64 : max_concurrency);
    memset(&g_get_batches[slot], 0, sizeof(S3GetBatch));
    g_get_batches[slot].used = 1;
    g_get_batches[slot].max_concurrency = conc;
    return (int64_t)(slot + 1);
}

int64_t bi_s3_get_batch_enqueue(
    int64_t batch_id,
    const uint8_t *url_ptr, size_t url_len,
    const uint8_t *ak_ptr, size_t ak_len,
    const uint8_t *sk_ptr, size_t sk_len,
    const uint8_t *st_ptr, size_t st_len,
    const uint8_t *rg_ptr, size_t rg_len
) {
    if (batch_id <= 0 || batch_id > BI_MAX_BATCHES || !g_get_batches[batch_id - 1].used) return -1;
    S3GetBatch *b = &g_get_batches[batch_id - 1];
    if (b->len == b->cap) {
        size_t next_cap = b->cap == 0 ? 32 : b->cap * 2;
        S3GetBatchItem *next = (S3GetBatchItem *)realloc(b->items, next_cap * sizeof(S3GetBatchItem));
        if (!next) { set_error("out of memory"); return -1; }
        b->items = next;
        b->cap = next_cap;
    }
    S3GetBatchItem *it = &b->items[b->len];
    memset(it, 0, sizeof(S3GetBatchItem));
    it->url = dup_cstr(url_ptr, url_len);
    it->session_token = (st_len > 0 && st_ptr) ? dup_cstr(st_ptr, st_len) : NULL;
    char *rg = (rg_len > 0 && rg_ptr) ? dup_cstr(rg_ptr, rg_len) : dup_cstr((const uint8_t *)"auto", 4);
    it->userpwd_len = ak_len + sk_len + 2;
    it->userpwd = (char *)malloc(it->userpwd_len);
    if (!it->url || !rg || !it->userpwd) {
        free(it->url); free(it->session_token); free(rg); free(it->userpwd);
        return -1;
    }
    snprintf(it->sigv4_cfg, sizeof(it->sigv4_cfg), "aws:amz:%s:s3", rg);
    free(rg);
    memcpy(it->userpwd, ak_ptr, ak_len);
    it->userpwd[ak_len] = ':';
    memcpy(it->userpwd + ak_len + 1, sk_ptr, sk_len);
    it->userpwd[ak_len + 1 + sk_len] = '\0';
    return (int64_t)(b->len++);
}

int32_t bi_s3_get_batch_run(int64_t batch_id) {
    if (batch_id <= 0 || batch_id > BI_MAX_BATCHES || !g_get_batches[batch_id - 1].used) return -1;
    S3GetBatch *b = &g_get_batches[batch_id - 1];
    if (b->len == 0) return 0;

    CURLM *multi = curl_multi_init();
    if (!multi) { set_error("curl_multi_init failed"); return -1; }
    curl_multi_setopt(multi, CURLMOPT_MAX_TOTAL_CONNECTIONS, (long)b->max_concurrency);
    curl_multi_setopt(multi, CURLMOPT_MAX_HOST_CONNECTIONS, (long)b->max_concurrency);
    curl_multi_setopt(multi, CURLMOPT_PIPELINING, CURLPIPE_MULTIPLEX);

    int active = 0;
    for (;;) {
        int64_t now = unix_time_ms();
        int pending = 0;
        int64_t soonest = 0;
        for (size_t i = 0; i < b->len; i++) {
            S3GetBatchItem *it = &b->items[i];
            if (it->done) continue;
            if (it->easy != NULL) { pending += 1; continue; }
            pending += 1;
            if (active < b->max_concurrency && it->next_retry_ms <= now) {
                if (start_get_item(multi, it)) active += 1;
            } else if (it->next_retry_ms > now) {
                if (soonest == 0 || it->next_retry_ms < soonest) soonest = it->next_retry_ms;
            }
        }
        if (pending == 0 && active == 0) break;

        int running = 0;
        curl_multi_perform(multi, &running);

        CURLMsg *msg = NULL;
        int msgs_left = 0;
        while ((msg = curl_multi_info_read(multi, &msgs_left)) != NULL) {
            if (msg->msg != CURLMSG_DONE) continue;
            CURL *easy = msg->easy_handle;
            S3GetBatchItem *it = NULL;
            curl_easy_getinfo(easy, CURLINFO_PRIVATE, &it);
            long http_code = -1;
            if (msg->data.result == CURLE_OK) {
                curl_easy_getinfo(easy, CURLINFO_RESPONSE_CODE, &http_code);
            }
            curl_multi_remove_handle(multi, easy);
            cleanup_get_item(it);
            active -= 1;
            it->status = (int32_t)http_code;
            if (it->status >= 200 && it->status < 300 && !it->body.oom) {
                it->done = 1;
            } else if (it->attempts < BI_S3_MAX_ATTEMPTS && (it->status < 0 || it->status == 429 || it->status >= 500)) {
                it->next_retry_ms = unix_time_ms() + (int64_t)it->attempts * 500;
            } else {
                it->done = 1;
            }
        }

        if (active > 0) {
            curl_multi_poll(multi, NULL, 0, 100, NULL);
        } else if (soonest > 0) {
            int64_t wait_ms = soonest - unix_time_ms();
            if (wait_ms > 0) sleep_ms(wait_ms > 200 ? 200 : wait_ms);
        }
    }
    curl_multi_cleanup(multi);
    return 0;
}

int32_t bi_s3_get_batch_status(int64_t batch_id, int64_t idx, int64_t *out_size) {
    if (out_size) *out_size = 0;
    if (batch_id <= 0 || batch_id > BI_MAX_BATCHES || !g_get_batches[batch_id - 1].used) return -1;
    S3GetBatch *b = &g_get_batches[batch_id - 1];
    if (idx < 0 || (size_t)idx >= b->len) return -1;
    if (out_size) *out_size = (int64_t)b->items[idx].body.len;
    return b->items[idx].status;
}

int64_t bi_s3_get_batch_copy_and_release(int64_t batch_id, int64_t idx, uint8_t *out_buf, size_t out_cap) {
    if (batch_id <= 0 || batch_id > BI_MAX_BATCHES || !g_get_batches[batch_id - 1].used) return -1;
    S3GetBatch *b = &g_get_batches[batch_id - 1];
    if (idx < 0 || (size_t)idx >= b->len) return -1;
    S3GetBatchItem *it = &b->items[idx];
    size_t copy = it->body.len < out_cap ? it->body.len : out_cap;
    if (copy > 0 && out_buf && it->body.buf) memcpy(out_buf, it->body.buf, copy);
    free(it->body.buf);
    it->body.buf = NULL;
    it->body.len = 0;
    it->body.cap = 0;
    return (int64_t)copy;
}

void bi_s3_get_batch_free(int64_t batch_id) {
    if (batch_id <= 0 || batch_id > BI_MAX_BATCHES || !g_get_batches[batch_id - 1].used) return;
    S3GetBatch *b = &g_get_batches[batch_id - 1];
    for (size_t i = 0; i < b->len; i++) {
        S3GetBatchItem *it = &b->items[i];
        cleanup_get_item(it);
        free(it->url);
        if (it->session_token) {
            memset(it->session_token, 0, strlen(it->session_token));
            free(it->session_token);
        }
        if (it->userpwd) {
            memset(it->userpwd, 0, it->userpwd_len);
            free(it->userpwd);
        }
        free(it->body.buf);
    }
    free(b->items);
    memset(b, 0, sizeof(S3GetBatch));
}
