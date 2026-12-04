/*
 * PoC: progressive tarpit for nginx.
 * Tracks request frequency per key in shared memory and delays responses using
 * a configurable function (linear/quadratic/exponential). Compose with native
 * limit_conn for per-requestor connection caps and limit_rate for bandwidth.
 */

#include <ngx_config.h>
#include <ngx_core.h>
#include <ngx_http.h>

#include <math.h>


typedef struct {
    u_char                       color;
    u_short                      len;
    ngx_queue_t                  queue;
    ngx_msec_t                   last;
    ngx_uint_t                   count;   /* decayed hit count */
    u_char                       data[1];
} ngx_http_progressive_tarpit_node_t;


typedef struct {
    ngx_rbtree_t                 rbtree;
    ngx_rbtree_node_t            sentinel;
    ngx_queue_t                  queue;
} ngx_http_progressive_tarpit_shctx_t;


typedef struct {
    ngx_http_progressive_tarpit_shctx_t  *sh;
    ngx_slab_pool_t                      *shpool;
    ngx_uint_t                            rate;  /* decay: counts per second */
    ngx_http_complex_value_t              key;
    ngx_str_t                             name;
} ngx_http_progressive_tarpit_ctx_t;


typedef struct {
    ngx_shm_zone_t              *shm_zone;
    ngx_uint_t                   func;    /* 0 linear, 1 quadratic, 2 exponential */
    ngx_msec_t                   base;
    double                       factor;
    ngx_msec_t                   max_delay;
} ngx_http_progressive_tarpit_conf_t;


static void ngx_http_progressive_tarpit_delay(ngx_http_request_t *r);
static ngx_int_t ngx_http_progressive_tarpit_lookup(
    ngx_http_progressive_tarpit_conf_t *ptcf, ngx_uint_t hash, ngx_str_t *key,
    ngx_uint_t *count);
static void ngx_http_progressive_tarpit_expire(
    ngx_http_progressive_tarpit_ctx_t *ctx, ngx_uint_t n);
static void *ngx_http_progressive_tarpit_create_conf(ngx_conf_t *cf);
static char *ngx_http_progressive_tarpit_merge_conf(ngx_conf_t *cf, void *parent,
    void *child);
static char *ngx_http_progressive_tarpit_zone(ngx_conf_t *cf, ngx_command_t *cmd,
    void *conf);
static char *ngx_http_progressive_tarpit(ngx_conf_t *cf, ngx_command_t *cmd,
    void *conf);
static ngx_int_t ngx_http_progressive_tarpit_init(ngx_conf_t *cf);


#define NGX_HTTP_TARPIT_LINEAR      0
#define NGX_HTTP_TARPIT_QUADRATIC   1
#define NGX_HTTP_TARPIT_EXPONENTIAL 2


static ngx_command_t ngx_http_progressive_tarpit_commands[] = {

    { ngx_string("progressive_tarpit_zone"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE123,
      ngx_http_progressive_tarpit_zone,
      0,
      0,
      NULL },

    { ngx_string("progressive_tarpit"),
      NGX_HTTP_MAIN_CONF|NGX_HTTP_SRV_CONF|NGX_HTTP_LOC_CONF|NGX_CONF_1MORE,
      ngx_http_progressive_tarpit,
      NGX_HTTP_LOC_CONF_OFFSET,
      0,
      NULL },

      ngx_null_command
};


static ngx_http_module_t ngx_http_progressive_tarpit_module_ctx = {
    NULL,                                  /* preconfiguration */
    ngx_http_progressive_tarpit_init,      /* postconfiguration */

    NULL,                                  /* create main configuration */
    NULL,                                  /* init main configuration */

    NULL,                                  /* create server configuration */
    NULL,                                  /* merge server configuration */

    ngx_http_progressive_tarpit_create_conf, /* create location configuration */
    ngx_http_progressive_tarpit_merge_conf   /* merge location configuration */
};


ngx_module_t ngx_http_progressive_tarpit_module = {
    NGX_MODULE_V1,
    &ngx_http_progressive_tarpit_module_ctx, /* module context */
    ngx_http_progressive_tarpit_commands,    /* module directives */
    NGX_HTTP_MODULE,                         /* module type */
    NULL,                                    /* init master */
    NULL,                                    /* init module */
    NULL,                                    /* init process */
    NULL,                                    /* init thread */
    NULL,                                    /* exit thread */
    NULL,                                    /* exit process */
    NULL,                                    /* exit master */
    NGX_MODULE_V1_PADDING
};


static ngx_int_t
ngx_http_progressive_tarpit_handler(ngx_http_request_t *r)
{
    ngx_str_t                         key;
    uint32_t                          hash;
    ngx_int_t                         rc;
    ngx_uint_t                        count;
    ngx_msec_t                        delay;
    double                            f, val;
    ngx_http_progressive_tarpit_conf_t  *ptcf;
    ngx_http_progressive_tarpit_ctx_t   *ctx;

    if (r->main != r) {
        return NGX_DECLINED;
    }

    ptcf = ngx_http_get_module_loc_conf(r, ngx_http_progressive_tarpit_module);

    if (ptcf->shm_zone == NULL) {
        return NGX_DECLINED;
    }

    if (ngx_http_get_module_ctx(r, ngx_http_progressive_tarpit_module) != NULL) {
        return NGX_DECLINED;
    }

    ctx = ptcf->shm_zone->data;

    if (ngx_http_complex_value(r, &ctx->key, &key) != NGX_OK) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    if (key.len == 0) {
        return NGX_DECLINED;
    }

    if (key.len > 65535) {
        ngx_log_error(NGX_LOG_ERR, r->connection->log, 0,
                      "progressive_tarpit: key too long: \"%V\"", &key);
        return NGX_DECLINED;
    }

    hash = ngx_crc32_short(key.data, key.len);

    ngx_shmtx_lock(&ctx->shpool->mutex);
    rc = ngx_http_progressive_tarpit_lookup(ptcf, hash, &key, &count);
    ngx_shmtx_unlock(&ctx->shpool->mutex);

    if (rc == NGX_ERROR) {
        return NGX_HTTP_SERVICE_UNAVAILABLE;
    }

    /* First hit has no delay; subsequent hits get progressively delayed. */
    if (count <= 1) {
        return NGX_DECLINED;
    }

    f = (double) (count - 1);
    switch (ptcf->func) {
    case NGX_HTTP_TARPIT_QUADRATIC:
        val = (double) ptcf->base * f * f * ptcf->factor;
        break;
    case NGX_HTTP_TARPIT_EXPONENTIAL:
        val = (double) ptcf->base * pow(ptcf->factor, f);
        break;
    default: /* linear */
        val = (double) ptcf->base * f * ptcf->factor;
        break;
    }

    if (val > (double) ptcf->max_delay) {
        delay = ptcf->max_delay;
    } else if (val < 0) {
        delay = 0;
    } else {
        delay = (ngx_msec_t) val;
    }

    if (delay == 0) {
        return NGX_DECLINED;
    }

    ngx_log_error(NGX_LOG_INFO, r->connection->log, 0,
                  "progressive_tarpit: delaying %Mms, count=%ui, key=\"%V\"",
                  delay, count, &key);

    if (ngx_handle_read_event(r->connection->read, 0) != NGX_OK) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    r->read_event_handler = ngx_http_test_reading;
    r->write_event_handler = ngx_http_progressive_tarpit_delay;

    r->connection->write->delayed = 1;
    ngx_add_timer(r->connection->write, delay);

    ngx_http_set_ctx(r, (void *) 1, ngx_http_progressive_tarpit_module);

    return NGX_AGAIN;
}


static void
ngx_http_progressive_tarpit_delay(ngx_http_request_t *r)
{
    ngx_event_t  *wev;

    wev = r->connection->write;

    ngx_log_debug0(NGX_LOG_DEBUG_HTTP, r->connection->log, 0,
                   "progressive_tarpit delay handler");

    if (wev->delayed) {

        if (ngx_handle_write_event(wev, 0) != NGX_OK) {
            ngx_http_finalize_request(r, NGX_HTTP_INTERNAL_SERVER_ERROR);
        }

        return;
    }

    /*
     * We are responsible for continuing the request after our timer fires.
     * Clear delayed/timedout state as limit_req does, then resume phases.
     */

    wev->timedout = 0;

    if (ngx_handle_read_event(r->connection->read, 0) != NGX_OK) {
        ngx_http_finalize_request(r, NGX_HTTP_INTERNAL_SERVER_ERROR);
        return;
    }

    r->read_event_handler = ngx_http_block_reading;
    r->write_event_handler = ngx_http_core_run_phases;

    ngx_http_core_run_phases(r);
}


static void
ngx_http_progressive_tarpit_rbtree_insert_value(ngx_rbtree_node_t *temp,
    ngx_rbtree_node_t *node, ngx_rbtree_node_t *sentinel)
{
    ngx_rbtree_node_t                  **p;
    ngx_http_progressive_tarpit_node_t   *ptn, *ptnt;

    for ( ;; ) {

        if (node->key < temp->key) {
            p = &temp->left;
        } else if (node->key > temp->key) {
            p = &temp->right;
        } else { /* node->key == temp->key */
            ptn = (ngx_http_progressive_tarpit_node_t *) &node->color;
            ptnt = (ngx_http_progressive_tarpit_node_t *) &temp->color;
            p = (ngx_memn2cmp(ptn->data, ptnt->data, ptn->len, ptnt->len) < 0)
                ? &temp->left : &temp->right;
        }

        if (*p == sentinel) {
            break;
        }

        temp = *p;
    }

    *p = node;
    node->parent = temp;
    node->left = sentinel;
    node->right = sentinel;
    ngx_rbt_red(node);
}


static ngx_int_t
ngx_http_progressive_tarpit_lookup(ngx_http_progressive_tarpit_conf_t *ptcf,
    ngx_uint_t hash, ngx_str_t *key, ngx_uint_t *count)
{
    size_t                                size;
    ngx_int_t                             rc;
    ngx_msec_t                            now;
    ngx_msec_int_t                        ms;
    ngx_rbtree_node_t                    *node, *sentinel;
    ngx_http_progressive_tarpit_ctx_t    *ctx;
    ngx_http_progressive_tarpit_node_t   *ptn;

    now = ngx_current_msec;
    ctx = ptcf->shm_zone->data;

    node = ctx->sh->rbtree.root;
    sentinel = ctx->sh->rbtree.sentinel;

    while (node != sentinel) {

        if (hash < node->key) {
            node = node->left;
            continue;
        }

        if (hash > node->key) {
            node = node->right;
            continue;
        }

        /* hash == node->key */
        ptn = (ngx_http_progressive_tarpit_node_t *) &node->color;
        rc = ngx_memn2cmp(key->data, ptn->data, key->len, (size_t) ptn->len);

        if (rc == 0) {
            ngx_queue_remove(&ptn->queue);
            ngx_queue_insert_head(&ctx->sh->queue, &ptn->queue);

            ms = (ngx_msec_int_t) (now - ptn->last);
            if (ms < 0) {
                ms = 0;
            }

            /* Decay count by configured rate, then add this hit. */
            {
                ngx_uint_t decayed = (ngx_uint_t) ((uint64_t) ctx->rate * ms / 1000);
                if (decayed > ptn->count) {
                    ptn->count = 0;
                } else {
                    ptn->count -= decayed;
                }
            }

            ptn->count++;
            ptn->last = now;
            *count = ptn->count;
            return NGX_OK;
        }

        node = (rc < 0) ? node->left : node->right;
    }

    *count = 1;

    size = offsetof(ngx_rbtree_node_t, color)
         + offsetof(ngx_http_progressive_tarpit_node_t, data)
         + key->len;

    ngx_http_progressive_tarpit_expire(ctx, 1);

    node = ngx_slab_alloc_locked(ctx->shpool, size);
    if (node == NULL) {
        ngx_http_progressive_tarpit_expire(ctx, 0);
        node = ngx_slab_alloc_locked(ctx->shpool, size);
        if (node == NULL) {
            return NGX_ERROR;
        }
    }

    node->key = hash;

    ptn = (ngx_http_progressive_tarpit_node_t *) &node->color;
    ptn->len = (u_short) key->len;
    ptn->count = 1;
    ptn->last = now;

    ngx_memcpy(ptn->data, key->data, key->len);

    ngx_rbtree_insert(&ctx->sh->rbtree, node);
    ngx_queue_insert_head(&ctx->sh->queue, &ptn->queue);

    return NGX_OK;
}


static void
ngx_http_progressive_tarpit_expire(ngx_http_progressive_tarpit_ctx_t *ctx,
    ngx_uint_t n)
{
    ngx_msec_t                            now;
    ngx_queue_t                          *q;
    ngx_msec_int_t                        ms;
    ngx_rbtree_node_t                    *node;
    ngx_http_progressive_tarpit_node_t   *ptn;

    now = ngx_current_msec;

    while (n < 3) {
        if (ngx_queue_empty(&ctx->sh->queue)) {
            return;
        }

        q = ngx_queue_last(&ctx->sh->queue);
        ptn = ngx_queue_data(q, ngx_http_progressive_tarpit_node_t, queue);

        if (n++ != 0) {
            ms = (ngx_msec_int_t) (now - ptn->last);
            ms = ngx_abs(ms);

            /* Expire entries idle for 60s or with decayed count == 0. */
            if (ms < 60000 && ptn->count > 0) {
                return;
            }
        }

        ngx_queue_remove(q);

        node = (ngx_rbtree_node_t *)
                   ((u_char *) ptn - offsetof(ngx_rbtree_node_t, color));

        ngx_rbtree_delete(&ctx->sh->rbtree, node);
        ngx_slab_free_locked(ctx->shpool, node);
    }
}


static ngx_int_t
ngx_http_progressive_tarpit_init_zone(ngx_shm_zone_t *shm_zone, void *data)
{
    ngx_http_progressive_tarpit_ctx_t  *octx = data;
    size_t                              len;
    ngx_http_progressive_tarpit_ctx_t  *ctx;

    ctx = shm_zone->data;

    if (octx) {
        ctx->sh = octx->sh;
        ctx->shpool = octx->shpool;
        return NGX_OK;
    }

    ctx->shpool = (ngx_slab_pool_t *) shm_zone->shm.addr;

    if (shm_zone->shm.exists) {
        ctx->sh = ctx->shpool->data;
        return NGX_OK;
    }

    ctx->sh = ngx_slab_alloc(ctx->shpool, sizeof(ngx_http_progressive_tarpit_shctx_t));
    if (ctx->sh == NULL) {
        return NGX_ERROR;
    }

    ctx->shpool->data = ctx->sh;

    ngx_rbtree_init(&ctx->sh->rbtree, &ctx->sh->sentinel,
                    ngx_http_progressive_tarpit_rbtree_insert_value);
    ngx_queue_init(&ctx->sh->queue);

    len = sizeof(" in progressive_tarpit zone \"\"") + shm_zone->shm.name.len;
    ctx->shpool->log_ctx = ngx_slab_alloc(ctx->shpool, len);
    if (ctx->shpool->log_ctx == NULL) {
        return NGX_ERROR;
    }

    ngx_sprintf(ctx->shpool->log_ctx, " in progressive_tarpit zone \"%V\"%Z",
                &shm_zone->shm.name);

    return NGX_OK;
}


static char *
ngx_http_progressive_tarpit_zone(ngx_conf_t *cf, ngx_command_t *cmd, void *conf)
{
    u_char                              *p;
    ssize_t                              size;
    ngx_str_t                           *value, name, s;
    ngx_uint_t                           i, rate;
    ngx_shm_zone_t                      *shm_zone;
    ngx_http_progressive_tarpit_ctx_t   *ctx;
    ngx_http_compile_complex_value_t     ccv;

    value = cf->args->elts;

    ctx = ngx_pcalloc(cf->pool, sizeof(ngx_http_progressive_tarpit_ctx_t));
    if (ctx == NULL) {
        return NGX_CONF_ERROR;
    }

    ngx_memzero(&ccv, sizeof(ngx_http_compile_complex_value_t));

    ccv.cf = cf;
    ccv.value = &value[1];
    ccv.complex_value = &ctx->key;

    if (ngx_http_compile_complex_value(&ccv) != NGX_OK) {
        return NGX_CONF_ERROR;
    }

    size = 0;
    rate = 1;
    name.len = 0;

    for (i = 2; i < cf->args->nelts; i++) {

        if (ngx_strncmp(value[i].data, "zone=", 5) == 0) {

            name.data = value[i].data + 5;
            p = (u_char *) ngx_strchr(name.data, ':');
            if (p == NULL) {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "invalid zone size \"%V\"", &value[i]);
                return NGX_CONF_ERROR;
            }

            name.len = p - name.data;
            s.data = p + 1;
            s.len = value[i].data + value[i].len - s.data;

            size = ngx_parse_size(&s);
            if (size == NGX_ERROR) {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "invalid zone size \"%V\"", &value[i]);
                return NGX_CONF_ERROR;
            }

            if (size < (ssize_t) (8 * ngx_pagesize)) {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "zone \"%V\" is too small", &value[i]);
                return NGX_CONF_ERROR;
            }

            continue;
        }

        if (ngx_strncmp(value[i].data, "rate=", 5) == 0) {
            rate = ngx_atoi(value[i].data + 5, value[i].len - 5);
            if (rate <= 0) {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "invalid rate \"%V\"", &value[i]);
                return NGX_CONF_ERROR;
            }
            continue;
        }

        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "invalid parameter \"%V\"", &value[i]);
        return NGX_CONF_ERROR;
    }

    if (name.len == 0) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "\"%V\" must have \"zone\" parameter", &cmd->name);
        return NGX_CONF_ERROR;
    }

    ctx->rate = rate;
    ctx->name = name;

    shm_zone = ngx_shared_memory_add(cf, &name, size,
                                     &ngx_http_progressive_tarpit_module);
    if (shm_zone == NULL) {
        return NGX_CONF_ERROR;
    }

    if (shm_zone->data) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "progressive_tarpit_zone \"%V\" is already bound",
                           &name);
        return NGX_CONF_ERROR;
    }

    shm_zone->init = ngx_http_progressive_tarpit_init_zone;
    shm_zone->data = ctx;

    return NGX_CONF_OK;
}


static char *
ngx_http_progressive_tarpit(ngx_conf_t *cf, ngx_command_t *cmd, void *conf)
{
    ngx_http_progressive_tarpit_conf_t *ptcf = conf;

    ngx_str_t  *value, s;
    ngx_uint_t  i;

    value = cf->args->elts;

    for (i = 1; i < cf->args->nelts; i++) {

        if (ngx_strncmp(value[i].data, "zone=", 5) == 0) {
            s.len = value[i].len - 5;
            s.data = value[i].data + 5;
            ptcf->shm_zone = ngx_shared_memory_add(cf, &s, 0,
                                   &ngx_http_progressive_tarpit_module);
            if (ptcf->shm_zone == NULL) {
                return NGX_CONF_ERROR;
            }
            continue;
        }

        if (ngx_strncmp(value[i].data, "func=", 5) == 0) {
            s.data = value[i].data + 5;
            s.len = value[i].len - 5;
            if (ngx_strcmp(s.data, "linear") == 0) {
                ptcf->func = NGX_HTTP_TARPIT_LINEAR;
            } else if (ngx_strcmp(s.data, "quadratic") == 0) {
                ptcf->func = NGX_HTTP_TARPIT_QUADRATIC;
            } else if (ngx_strcmp(s.data, "exponential") == 0) {
                ptcf->func = NGX_HTTP_TARPIT_EXPONENTIAL;
            } else {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "invalid func \"%V\"", &value[i]);
                return NGX_CONF_ERROR;
            }
            continue;
        }

        if (ngx_strncmp(value[i].data, "base=", 5) == 0) {
            s.data = value[i].data + 5;
            s.len = value[i].len - 5;
            ptcf->base = ngx_parse_time(&s, 0);
            if (ptcf->base == (ngx_msec_t) NGX_ERROR) {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "invalid base \"%V\"", &value[i]);
                return NGX_CONF_ERROR;
            }
            continue;
        }

        if (ngx_strncmp(value[i].data, "factor=", 7) == 0) {
            s.data = value[i].data + 7;
            s.len = value[i].len - 7;
            ptcf->factor = ngx_atofp(s.data, s.len, 3);
            if (ptcf->factor == NGX_ERROR) {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "invalid factor \"%V\"", &value[i]);
                return NGX_CONF_ERROR;
            }
            ptcf->factor /= 1000.0;
            continue;
        }

        if (ngx_strncmp(value[i].data, "max=", 4) == 0) {
            s.data = value[i].data + 4;
            s.len = value[i].len - 4;
            ptcf->max_delay = ngx_parse_time(&s, 0);
            if (ptcf->max_delay == (ngx_msec_t) NGX_ERROR) {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "invalid max \"%V\"", &value[i]);
                return NGX_CONF_ERROR;
            }
            continue;
        }

        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "invalid parameter \"%V\"", &value[i]);
        return NGX_CONF_ERROR;
    }

    if (ptcf->shm_zone == NULL) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "\"progressive_tarpit\" requires \"zone\"");
        return NGX_CONF_ERROR;
    }

    return NGX_CONF_OK;
}


static void *
ngx_http_progressive_tarpit_create_conf(ngx_conf_t *cf)
{
    ngx_http_progressive_tarpit_conf_t  *conf;

    conf = ngx_pcalloc(cf->pool, sizeof(ngx_http_progressive_tarpit_conf_t));
    if (conf == NULL) {
        return NULL;
    }

    conf->shm_zone = NULL;
    conf->func = NGX_HTTP_TARPIT_LINEAR;
    conf->base = NGX_CONF_UNSET_MSEC;
    conf->factor = NGX_CONF_UNSET;
    conf->max_delay = NGX_CONF_UNSET_MSEC;

    return conf;
}


static char *
ngx_http_progressive_tarpit_merge_conf(ngx_conf_t *cf, void *parent, void *child)
{
    ngx_http_progressive_tarpit_conf_t *prev = parent;
    ngx_http_progressive_tarpit_conf_t *conf = child;

    if (conf->shm_zone == NULL) {
        conf->shm_zone = prev->shm_zone;
        conf->func = prev->func;
    }

    ngx_conf_merge_msec_value(conf->base, prev->base, 200);
    ngx_conf_merge_value(conf->factor, prev->factor, 1.0);
    ngx_conf_merge_msec_value(conf->max_delay, prev->max_delay, 10000);

    return NGX_CONF_OK;
}


static ngx_int_t
ngx_http_progressive_tarpit_init(ngx_conf_t *cf)
{
    ngx_http_handler_pt        *h;
    ngx_http_core_main_conf_t  *cmcf;

    cmcf = ngx_http_conf_get_module_main_conf(cf, ngx_http_core_module);

    h = ngx_array_push(&cmcf->phases[NGX_HTTP_PREACCESS_PHASE].handlers);
    if (h == NULL) {
        return NGX_ERROR;
    }

    *h = ngx_http_progressive_tarpit_handler;

    return NGX_OK;
}
