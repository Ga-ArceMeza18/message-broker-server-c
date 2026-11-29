#define _GNU_SOURCE

#include "protocol.h"

#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#define BENCH_MAX_BROKERS   16
#define BENCH_MAX_PARTS     256
#define BENCH_COMMIT_EVERY  50
#define BENCH_MAX_KEYS      4096
#define BENCH_ACKS0_WINDOW  32

//Configuracion del benchmark
typedef struct {
    char host[128];
    int port;
    char topic[PROTO_MAX_TOPIC_LEN];
    char key_prefix[64];
    char csv_path[256];
    int threads;
    int messages_per_thread;
    int payload_size;
    proto_acks_t acks;

    // Varios brokers
    char broker_host[BENCH_MAX_BROKERS][128];
    int broker_port[BENCH_MAX_BROKERS];
    int nbrokers;

    // Consumidores y grupo
    int consumers;
    char group[PROTO_MAX_GROUP_LEN];
    int idle_ms;

    // Escenarios y metadatos 
    double hot_key_ratio;
    int repeat;
    int partitions;
    int replication;
    bool create_topic;
    char env[64];
    int timeout_ms;

    // Pool de claves 
    int keys;
    int cluster_size;
    int settle_ms;
    char scenario[64];

} 

bench_cfg_t;

// Estadisticas y muestras de latencia por hilo 
typedef struct {
    int thread_id;
    const bench_cfg_t *cfg;
    long ok_count;
    long err_count;
    double total_latency_ms;
    double max_latency_ms;
    double *latencies_ms;
    int recorded_count;

    bool created;
    double end_ms;
    int member_id;
    long consumed_count;
    long consumed_bytes;
    double last_msg_ms;
    long redirects;
    char pad[64];   // evita false sharing entre hilos

} 

worker_stats_t;

// metricas calculadas
typedef struct {
    long total_msgs;
    long total_ok;
    long total_err;
    double total_ms;
    double throughput_msg_s;
    double avg_latency_ms;
    double max_latency_ms;
    double p50_ms;
    double p99_ms;
    double mb_s;
    long consumed;
    double consumer_msg_s;
    long redirects;

} 
bench_summary_t;

// todos los hilos se conectan y arrancan juntos
typedef struct {
    pthread_mutex_t mtx;
    pthread_cond_t cv;
    int ready;
    bool go;

} 
gate_t;

static gate_t g_gate = { PTHREAD_MUTEX_INITIALIZER, PTHREAD_COND_INITIALIZER, 0, false };
static atomic_bool g_producers_done = false;


static atomic_int g_key_leader[BENCH_MAX_KEYS + 1];

//tiempo actual en milisegundos
static double now_ms(void){
 struct timespec ts;
 clock_gettime(CLOCK_MONOTONIC, &ts);

return (double)ts.tv_sec * 1000.0 + (double)ts.tv_nsec / 1000000.0;
}

// Duerme n milisegundos
static void sleep_ms(int ms)
{
    struct timespec ts;
    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (long)(ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

/* Muestra como ejecutar mbbench */
static void print_usage(const char *prog){
fprintf(stderr,
        "Uso: %s [--host <host>] [--port <puerto>] --topic <nombre>\n"
        "        [--threads <n>] [--messages <n>] [--size <bytes>]\n"
        "        [--acks 0|1|all] [--csv <archivo.csv>]\n"
        "        [--brokers h1:p1,h2:p2,...] [--cluster <n>] [--producers <n>] [--consumers <n>]\n"
        "        [--group <grupo>] [--hot-key-ratio <0..1>] [--keys <n>] [--repeat <n>]\n"
        "        [--create-topic] [--partitions <n>] [--replication <n>] [--settle <ms>]\n"
        "        [--env <etiqueta>] [--timeout <ms>] [--idle <ms>] [--scenario <etiqueta>]\n"
        "  --brokers debe listar los brokers en orden de rank (el rank 0 es el coordinador).\n"
        "  --cluster n equivale a --brokers host:port,host:port+1,...,host:port+n-1\n",
        prog);
}


static bool parse_acks(const char *s, proto_acks_t *out)
{
    if (strcmp(s, "0") == 0) {
        *out = PROTO_ACKS_NONE;
        return true;
    }
    if (strcmp(s, "1") == 0) {
        *out = PROTO_ACKS_LEADER;
        return true;
    }
    if (strcmp(s, "all") == 0 || strcmp(s, "-1") == 0) {
        *out = PROTO_ACKS_ALL;
        return true;
    }
    return false;
}

//Convierte una cadena a entero positivo 
static bool parse_pos_int(const char *s, int *out)
{
    if (s == NULL || s[0] == '\0')
        return false;

    char *end = NULL;
    long v = strtol(s, &end, 10);
    if (*end != '\0' || v <= 0 || v > 10000000)
        return false;

    *out = (int)v;
    return true;
}

//Convierte una cadena a un numero entre 0 y 1
static bool parse_ratio(const char *s, double *out)
{
    if (s == NULL || s[0] == '\0')
        return false;

    char *end = NULL;
    double v = strtod(s, &end);
    if (*end != '\0' || v < 0.0 || v > 1.0)
        return false;

    *out = v;
    return true;
}

//Convierte "h1:p1,h2:p2" en la lista de brokers
static bool parse_brokers(const char *s, bench_cfg_t *cfg)
{
    char tmp[512];
    snprintf(tmp, sizeof(tmp), "%s", s);
    cfg->nbrokers = 0;

    char *save = NULL;
    for (char *tok = strtok_r(tmp, ",", &save); tok != NULL; tok = strtok_r(NULL, ",", &save)) {
        if (cfg->nbrokers >= BENCH_MAX_BROKERS)
            return false;

        char *colon = strrchr(tok, ':');
        if (colon == NULL || colon == tok)
            return false;

        *colon = '\0';
        int p = 0;
        if (!parse_pos_int(colon + 1, &p) || p > 65535)
            return false;

        snprintf(cfg->broker_host[cfg->nbrokers], sizeof(cfg->broker_host[0]), "%s", tok);
        cfg->broker_port[cfg->nbrokers] = p;
        cfg->nbrokers++;
    }

    return cfg->nbrokers > 0;
}

// Lee y valida los argumentos de linea de comandos
static bool parse_bench_args(int argc, char **argv, bench_cfg_t *cfg)
{
memset(cfg, 0, sizeof(*cfg));
snprintf(cfg->host, sizeof(cfg->host), "127.0.0.1");
cfg->port = 9092;
snprintf(cfg->key_prefix, sizeof(cfg->key_prefix), "k");
cfg->threads = 4;
cfg->messages_per_thread = 100;
cfg->payload_size = 64;
cfg->acks = PROTO_ACKS_LEADER;
cfg->consumers = 0;
snprintf(cfg->group, sizeof(cfg->group), "mbbench");
cfg->idle_ms = 2000;
cfg->hot_key_ratio = 0.0;
cfg->repeat = 1;
cfg->timeout_ms = 5000;
snprintf(cfg->env, sizeof(cfg->env), "local");
cfg->keys = 256;
cfg->cluster_size = 0;
cfg->settle_ms = 500;
snprintf(cfg->scenario, sizeof(cfg->scenario), "manual");

for (int i = 1; i < argc; i++) {
    const char *arg = argv[i];

if (strcmp(arg, "--host") == 0 && i + 1 < argc) {
    snprintf(cfg->host, sizeof(cfg->host), "%s", argv[++i]);
} else if (strcmp(arg, "--port") == 0 && i + 1 < argc) {
    int p = 0;
    if (!parse_pos_int(argv[++i], &p) || p > 65535)
        return false;

    cfg->port = p;
} else if (strcmp(arg, "--brokers") == 0 && i + 1 < argc) {
    if (!parse_brokers(argv[++i], cfg))
        return false;

} else if (strcmp(arg, "--topic") == 0 && i + 1 < argc) {
    snprintf(cfg->topic, sizeof(cfg->topic), "%s", argv[++i]);
} else if ((strcmp(arg, "--threads") == 0 || strcmp(arg, "--producers") == 0) && i + 1 < argc) {
    if (!parse_pos_int(argv[++i], &cfg->threads))
        return false;

} else if (strcmp(arg, "--consumers") == 0 && i + 1 < argc) {
    const char *v = argv[++i];
    if (strcmp(v, "0") == 0)
        cfg->consumers = 0;
    else if (!parse_pos_int(v, &cfg->consumers))
        return false;

} else if (strcmp(arg, "--group") == 0 && i + 1 < argc) {
    snprintf(cfg->group, sizeof(cfg->group), "%s", argv[++i]);
} else if (strcmp(arg, "--idle") == 0 && i + 1 < argc) {
    if (!parse_pos_int(argv[++i], &cfg->idle_ms))
        return false;

} else if (strcmp(arg, "--messages") == 0 && i + 1 < argc) {
    if (!parse_pos_int(argv[++i], &cfg->messages_per_thread))
        return false;

} else if (strcmp(arg, "--size") == 0 && i + 1 < argc) {
    int sz = 0;
    if (!parse_pos_int(argv[++i], &sz) || sz > PROTO_MAX_PAYLOAD)
        return false;

    cfg->payload_size = sz;
} else if (strcmp(arg, "--acks") == 0 && i + 1 < argc) {
    if (!parse_acks(argv[++i], &cfg->acks))
        return false;

} else if (strcmp(arg, "--hot-key-ratio") == 0 && i + 1 < argc) {
    if (!parse_ratio(argv[++i], &cfg->hot_key_ratio))
        return false;

} else if (strcmp(arg, "--repeat") == 0 && i + 1 < argc) {
    if (!parse_pos_int(argv[++i], &cfg->repeat))
        return false;

} else if (strcmp(arg, "--partitions") == 0 && i + 1 < argc) {
    if (!parse_pos_int(argv[++i], &cfg->partitions))
        return false;

} else if (strcmp(arg, "--replication") == 0 && i + 1 < argc) {
    if (!parse_pos_int(argv[++i], &cfg->replication))
        return false;

} else if (strcmp(arg, "--create-topic") == 0) {
    cfg->create_topic = true;
} else if (strcmp(arg, "--env") == 0 && i + 1 < argc) {
    snprintf(cfg->env, sizeof(cfg->env), "%s", argv[++i]);
} else if (strcmp(arg, "--timeout") == 0 && i + 1 < argc) {
    if (!parse_pos_int(argv[++i], &cfg->timeout_ms))
        return false;

} else if (strcmp(arg, "--keys") == 0 && i + 1 < argc) {
    if (!parse_pos_int(argv[++i], &cfg->keys) || cfg->keys > BENCH_MAX_KEYS)
        return false;

} else if (strcmp(arg, "--cluster") == 0 && i + 1 < argc) {
    if (!parse_pos_int(argv[++i], &cfg->cluster_size) || cfg->cluster_size > BENCH_MAX_BROKERS)
        return false;

} else if (strcmp(arg, "--settle") == 0 && i + 1 < argc) {
    if (!parse_pos_int(argv[++i], &cfg->settle_ms))
        return false;

} else if (strcmp(arg, "--scenario") == 0 && i + 1 < argc) {
    snprintf(cfg->scenario, sizeof(cfg->scenario), "%s", argv[++i]);
} else if (strcmp(arg, "--csv") == 0 && i + 1 < argc) {
    snprintf(cfg->csv_path, sizeof(cfg->csv_path), "%s", argv[++i]);
} else {

    return false;
    
   }
 }

   
    if (cfg->nbrokers == 0 && cfg->cluster_size > 0) {
        if (cfg->port + cfg->cluster_size - 1 > 65535)
            return false;

        for (int b = 0; b < cfg->cluster_size; b++) {
            snprintf(cfg->broker_host[b], sizeof(cfg->broker_host[0]), "%s", cfg->host);
            cfg->broker_port[b] = cfg->port + b;
        }
        cfg->nbrokers = cfg->cluster_size;
    }


    if (cfg->nbrokers == 0) {
        snprintf(cfg->broker_host[0], sizeof(cfg->broker_host[0]), "%s", cfg->host);
        cfg->broker_port[0] = cfg->port;
        cfg->nbrokers = 1;
    }

    if (cfg->create_topic && (cfg->partitions <= 0 || cfg->replication <= 0))
        return false;

    return cfg->topic[0] != '\0';
}

// Prepara una peticion PROTO_OP_PRODUCE
static void fill_produce_request(request_t *req, const bench_cfg_t *cfg, int thread_id, int seq, unsigned int *seed, int *out_slot)
{
    memset(req, 0, sizeof(*req));
    req->op = PROTO_OP_PRODUCE;
    snprintf(req->topic, sizeof(req->topic), "%s", cfg->topic);

    // Clave caliente: con probabilidad hot_key_ratio se usa siempre la misma clave
    if (cfg->hot_key_ratio > 0.0 && ((double)rand_r(seed) / (double)RAND_MAX) < cfg->hot_key_ratio) {
        snprintf(req->key, sizeof(req->key), "%s-hot", cfg->key_prefix);
        *out_slot = BENCH_MAX_KEYS;
    } else {
        // Pool de cfg->keys claves: el broker solo acepta la clave en el lider de su particion
        int slot = (thread_id + seq) % cfg->keys;
        snprintf(req->key, sizeof(req->key), "%s-%d", cfg->key_prefix, slot);
        *out_slot = slot;
    }
    req->acks = cfg->acks;
    req->value_len = (size_t)cfg->payload_size;

    for (int i = 0; i < cfg->payload_size; i++) {
        req->value[i] = (unsigned char)('a' + ((seq + i) % 26));
    }
}

// Envia la peticion y espera la respuesta
static int roundtrip(int fd, const request_t *req, response_t *resp)
{
    if (proto_send_request(fd, req) < 0 || proto_recv_response(fd, resp) < 0)
        return -1;

    resp->text_info[sizeof(resp->text_info) - 1] = '\0';
    return 0;
}

// Avisa que el hilo termino su preparacion 
static void gate_arrive(void)
{
    pthread_mutex_lock(&g_gate.mtx);
    g_gate.ready++;
    pthread_cond_broadcast(&g_gate.cv);
    pthread_mutex_unlock(&g_gate.mtx);
}

// Espera la señal de arranque dada por run_scenario()
static void gate_wait_go(void)
{
    pthread_mutex_lock(&g_gate.mtx);
    while (!g_gate.go) {
        pthread_cond_wait(&g_gate.cv, &g_gate.mtx);
    }
    pthread_mutex_unlock(&g_gate.mtx);
}

// Evita que send/recv se bloqueen para siempre 
static void set_socket_timeouts(int fd, int timeout_ms)
{
    struct timeval tv;
    tv.tv_sec = timeout_ms / 1000;
    tv.tv_usec = (timeout_ms % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
}

// acks=0: lee una respuesta pendiente de la ventana 
static int acks0_drain_one(worker_stats_t *st, int fd)
{
    response_t resp;
    if (proto_recv_response(fd, &resp) < 0)
        return -1;

    if (resp.status == PROTO_STATUS_OK) {
        st->ok_count++;
    } else {
        st->err_count++;
    }
    return 0;
}

// acks=0: lee todas las respuestas pendientes de una conexion
static int acks0_drain_all(worker_stats_t *st, int fd, int *pending)
{
    while (*pending > 0) {
        if (acks0_drain_one(st, fd) != 0)
            return -1;
        (*pending)--;
    }
    return 0;
}

// Rutina de cada hilo worker
// Función que ejecuta cada hilo creado en run_scenario()
static void *worker_routine(void *arg)
{
    worker_stats_t *st = (worker_stats_t *)arg;
    const bench_cfg_t *cfg = st->cfg;
    
    unsigned int seed = 12345u + (unsigned int)st->thread_id;
    int home = st->thread_id % cfg->nbrokers;
    int fds[BENCH_MAX_BROKERS];
    int pending[BENCH_MAX_BROKERS];
    bool dead = false;
    for (int j = 0; j < BENCH_MAX_BROKERS; j++) {
        fds[j] = -1;
        pending[j] = 0;
    }

    // Abre una conexión TCP del hilo hacia el host y puerto del broker
    fds[home] = proto_connect(cfg->broker_host[home], cfg->broker_port[home]);
    if (fds[home] < 0) {
        st->err_count += cfg->messages_per_thread;
        gate_arrive();
        st->end_ms = now_ms();
    return NULL;

    }
    set_socket_timeouts(fds[home], cfg->timeout_ms);

    // Avisa que ya está conectado y espera la señal de arranque
    gate_arrive();
    gate_wait_go();

    // Bucle para enviar y recibir la cantidad de mensajes
    for (int i = 0; i < cfg->messages_per_thread; i++) {
        request_t req;
        response_t resp;
        int slot = 0;
        // Arma el mensaje PROTO_OP_PRODUCE 
        fill_produce_request(&req, cfg, st->thread_id, i, &seed, &slot);

        // Broker al que se enviara
        int target = atomic_load(&g_key_leader[slot]);
        if (target < 0 || target >= cfg->nbrokers) {
            target = home;
        }

        // acks=0: si ya se conoce el lider de la clave no se espera la respuesta
        // La latencia de estos mensajes es el tiempo de envio.
        if (cfg->acks == PROTO_ACKS_NONE && atomic_load(&g_key_leader[slot]) >= 0) {
            bool fail = false;

            if (fds[target] < 0) {
                fds[target] = proto_connect(cfg->broker_host[target], cfg->broker_port[target]);
                if (fds[target] < 0) {
                    fail = true;
                } else {
                    set_socket_timeouts(fds[target], cfg->timeout_ms);
                }
            }

            if (!fail && pending[target] >= BENCH_ACKS0_WINDOW) {
                if (acks0_drain_one(st, fds[target]) != 0) {
                    fail = true;
                } else {
                    pending[target]--;
                }
            }

            double t0 = now_ms();
            if (!fail && proto_send_request(fds[target], &req) < 0) {
                fail = true;
            }
            double sent = now_ms() - t0;

            if (fail) {
                st->err_count += cfg->messages_per_thread - i;
                for (int j = 0; j < BENCH_MAX_BROKERS; j++) {
                    st->err_count += pending[j];
                }
                dead = true;
                break;
            }

            pending[target]++;

            // Acumula la latencia 
            st->total_latency_ms += sent;

            // Actualiza la latencia máxima
            if (sent > st->max_latency_ms) {
                st->max_latency_ms = sent;
            }

            // Guarda la muestra en el arreglo del hilo para calcular p50 y p99 después
            if (st->latencies_ms != NULL && st->recorded_count < cfg->messages_per_thread) {
                st->latencies_ms[st->recorded_count++] = sent;
            }

            continue;
        }

        bool io_failed = false;
        bool answered = false;
        double elapsed = 0.0;

        for (int attempt = 0; attempt <= cfg->nbrokers && !answered; attempt++) {
            if (fds[target] < 0) {
                fds[target] = proto_connect(cfg->broker_host[target], cfg->broker_port[target]);
                if (fds[target] < 0) {
                    io_failed = true;
                    break;
                }
                set_socket_timeouts(fds[target], cfg->timeout_ms);
            }

            if (pending[target] > 0 && acks0_drain_all(st, fds[target], &pending[target]) != 0) {
                io_failed = true;
                break;
            }

            // Guarda el tiempo inicial en microsegundos
            double t0 = now_ms();

            // Envía la petición y espera la respuesta
            if (proto_send_request(fds[target], &req) < 0 || proto_recv_response(fds[target], &resp) < 0) {
                io_failed = true;
                break;
            }

            // Calcula cuánto tardó el ciclo completo de envío + respuesta en milisegundos
            elapsed = now_ms() - t0;
            resp.text_info[sizeof(resp.text_info) - 1] = '\0';

            int pid = 0;
            int leader = -1;
            if (resp.status != PROTO_STATUS_OK &&
                sscanf(resp.text_info, "Partition %d is led by broker %d", &pid, &leader) == 2 &&
                leader >= 0 && leader < cfg->nbrokers && leader != target) {
                atomic_store(&g_key_leader[slot], leader);
                target = leader;
                st->redirects++;
                continue;
            }

            answered = true;
        }

        if (io_failed) {
            st->err_count += cfg->messages_per_thread - i;
            for (int j = 0; j < BENCH_MAX_BROKERS; j++) {
                st->err_count += pending[j];
            }
            dead = true;
            break;
        }

        if (!answered) {
            st->err_count++;
            continue;
        }

        // Revisa si el broker respondió OK o error 
        if (resp.status == PROTO_STATUS_OK) {
            if (atomic_load(&g_key_leader[slot]) != target) {
                atomic_store(&g_key_leader[slot], target);
            }

            st->ok_count++;

            // Acumula la latencia 
            st->total_latency_ms += elapsed;

            // Actualiza la latencia máxima
            if (elapsed > st->max_latency_ms) {
                st->max_latency_ms = elapsed;
            }

            // Guarda la muestra en el arreglo del hilo para calcular p50 y p99 después
            if (st->latencies_ms != NULL && st->recorded_count < cfg->messages_per_thread) {
                st->latencies_ms[st->recorded_count++] = elapsed;
            }
        } else {
            st->err_count++;
        }

    }

    for (int j = 0; !dead && j < BENCH_MAX_BROKERS; j++) {
        if (fds[j] >= 0 && acks0_drain_all(st, fds[j], &pending[j]) != 0) {
            st->err_count += pending[j];
            pending[j] = 0;
        }
    }

    st->end_ms = now_ms();

    // Cierra el socket TCP 
    for (int j = 0; j < BENCH_MAX_BROKERS; j++) {
        if (fds[j] >= 0)
            close(fds[j]);
    }
    return NULL;

}

// Confirma el ultimo offset procesado de cada particion pendiente
static bool commit_offsets(int fd, const bench_cfg_t *cfg, int member_id, const long *last_off, bool *dirty)
{
    for (int p = 0; p < BENCH_MAX_PARTS; p++) {
        if (!dirty[p])
            continue;

        request_t req;
        response_t resp;
        memset(&req, 0, sizeof(req));
        req.op = PROTO_OP_CONSUME_COMMIT;
        snprintf(req.topic, sizeof(req.topic), "%s", cfg->topic);
        snprintf(req.group, sizeof(req.group), "%s", cfg->group);
        req.member_id = member_id;
        req.partition_id = p;
        req.offset = last_off[p];

        if (roundtrip(fd, &req, &resp) != 0)
            return false;

        dirty[p] = false;
    }

    return true;
}

// Pide TOPIC_DESCRIBE y devuelve el numero de particiones del topico 
static int describe_partitions(int fd, const bench_cfg_t *cfg)
{
    request_t req;
    response_t resp;
    memset(&req, 0, sizeof(req));
    req.op = PROTO_OP_TOPIC_DESCRIBE;
    snprintf(req.topic, sizeof(req.topic), "%s", cfg->topic);

    if (roundtrip(fd, &req, &resp) != 0 || resp.status != PROTO_STATUS_OK)
        return -1;

    const char *p = strstr(resp.text_info, "Partitions: ");
    if (p == NULL)
        return -1;

    int n = atoi(p + strlen("Partitions: "));
    return (n > 0) ? n : -1;
}

// Rutina de cada hilo consumidor
// Los grupos viven en un solo broker (consumer_groups es local) y el miembro queda atado a su
// conexion, asi que todos los consumidores usan el broker 0. El JOIN no devuelve las particiones
// asignadas: se hace FETCH por particion y las que no estan asignadas responden error.
static void *consumer_routine(void *arg)
{
    worker_stats_t *st = (worker_stats_t *)arg;
    const bench_cfg_t *cfg = st->cfg;

    int fd = proto_connect(cfg->broker_host[0], cfg->broker_port[0]);
    if (fd < 0) {
        st->err_count++;
        gate_arrive();
        st->end_ms = now_ms();
        return NULL;
    }
    set_socket_timeouts(fd, cfg->timeout_ms);

    request_t req;
    response_t resp;

    // Numero de particiones del topico
    int nparts = describe_partitions(fd, cfg);
    if (nparts <= 0) {
        nparts = cfg->partitions;
    }
    if (nparts > BENCH_MAX_PARTS) {
        nparts = BENCH_MAX_PARTS;
    }
    if (nparts <= 0) {
        st->err_count++;
        gate_arrive();
        st->end_ms = now_ms();
        close(fd);
        return NULL;
    }

    // Se une al grupo (antes de la compuerta, para que el rebalanceo ocurra antes de medir)
    memset(&req, 0, sizeof(req));
    req.op = PROTO_OP_CONSUME_JOIN;
    snprintf(req.topic, sizeof(req.topic), "%s", cfg->topic);
    snprintf(req.group, sizeof(req.group), "%s", cfg->group);

    if (roundtrip(fd, &req, &resp) != 0 || resp.status != PROTO_STATUS_OK) {
        st->err_count++;
        gate_arrive();
        st->end_ms = now_ms();
        close(fd);
        return NULL;
    }
    st->member_id = resp.member_id;

    gate_arrive();
    gate_wait_go();

    long next_off[BENCH_MAX_PARTS];
    long last_off[BENCH_MAX_PARTS];
    bool dirty[BENCH_MAX_PARTS];
    double skip_until[BENCH_MAX_PARTS];
    for (int p = 0; p < BENCH_MAX_PARTS; p++) {
        next_off[p] = -1;
        last_off[p] = -1;
        dirty[p] = false;
        skip_until[p] = 0.0;
    }

    double idle_start_ms = -1.0;
    long since_commit = 0;
    bool failed = false;

    while (!failed) {
        bool got_any = false;

        for (int p = 0; p < nparts; p++) {
            double now = now_ms();
            if (now < skip_until[p])
                continue;

            memset(&req, 0, sizeof(req));
            req.op = PROTO_OP_CONSUME_FETCH;
            snprintf(req.topic, sizeof(req.topic), "%s", cfg->topic);
            snprintf(req.group, sizeof(req.group), "%s", cfg->group);
            req.member_id = st->member_id;
            req.partition_id = p;
            req.from_beginning = (next_off[p] < 0);
            req.offset = req.from_beginning ? 0 : next_off[p];

            if (roundtrip(fd, &req, &resp) != 0) {
                st->err_count++;
                failed = true;
                break;
            }

            if (resp.status == PROTO_STATUS_OK) {
                if (resp.data_len > 0) {
                    st->consumed_count++;
                    st->consumed_bytes += (long)resp.data_len;
                    st->last_msg_ms = now_ms();
                    got_any = true;

                    next_off[p] = resp.offset + 1;
                    last_off[p] = resp.offset;
                    dirty[p] = true;

                    if (++since_commit >= BENCH_COMMIT_EVERY) {
                        commit_offsets(fd, cfg, st->member_id, last_off, dirty);
                        since_commit = 0;
                    }
                }
            } else if (strstr(resp.text_info, "not stored") != NULL) {
                skip_until[p] = now + 1e15;
            } else {
                skip_until[p] = now + 200.0;
            }
        }

        if (failed)
            break;

        if (got_any) {
            idle_start_ms = -1.0;
        } else {
            if (atomic_load(&g_producers_done)) {
                double t = now_ms();
                if (idle_start_ms < 0.0) {
                    idle_start_ms = t;
                } else if (t - idle_start_ms >= (double)cfg->idle_ms) {
                    break;
                }
            }
            sleep_ms(1);
        }
    }

    commit_offsets(fd, cfg, st->member_id, last_off, dirty);

    st->end_ms = now_ms();
    close(fd);
    return NULL;
}

// Comparador para qsort para valores double 
static int cmp_double(const void *a, const void *b)
{
    double da = *(const double *)a;
    double db = *(const double *)b;
if (da < db)
    return -1;
 if (da > db)
     return 1;

return 0;

}

// Mediana de n valores, las repeticiones del benchmark
static double median_of(const double *v, int n)
{
    if (n <= 0)
        return 0.0;

    double *tmp = malloc((size_t)n * sizeof(double));
    if (tmp == NULL)
        return 0.0;

    memcpy(tmp, v, (size_t)n * sizeof(double));
    qsort(tmp, (size_t)n, sizeof(double), cmp_double);

    double m = (n % 2 == 1) ? tmp[n / 2] : (tmp[n / 2 - 1] + tmp[n / 2]) / 2.0;
    free(tmp);
    return m;
}

// Ejecuta el escenario multihilo y devuelve el tiempo 
static double run_scenario(const bench_cfg_t *cfg, worker_stats_t *stats, worker_stats_t *cstats, double *out_start_ms)
{
 pthread_t *threads = calloc((size_t)cfg->threads, sizeof(pthread_t));
 pthread_t *cthreads = calloc((size_t)cfg->consumers + 1, sizeof(pthread_t));
if (threads == NULL || cthreads == NULL) {
    free(threads);
    free(cthreads);
    for (int i = 0; i < cfg->threads; i++) {
        stats[i].err_count += cfg->messages_per_thread;
    }
    
    *out_start_ms = now_ms();
return 0.0;
    }

pthread_mutex_lock(&g_gate.mtx);
g_gate.ready = 0;
g_gate.go = false;
pthread_mutex_unlock(&g_gate.mtx);
atomic_store(&g_producers_done, false);
for (int k = 0; k <= BENCH_MAX_KEYS; k++) {
    atomic_store(&g_key_leader[k], -1);
}

int expected = 0;

for (int i = 0; i < cfg->consumers; i++) {
    cstats[i].thread_id = i;
    cstats[i].cfg = cfg;
    if (pthread_create(&cthreads[i], NULL, consumer_routine, &cstats[i]) == 0) {
        cstats[i].created = true;
        expected++;
    } else {
        cstats[i].err_count++;
    }
}

for (int i = 0; i < cfg->threads; i++) {
    stats[i].thread_id = i;
    stats[i].cfg = cfg;
    if (pthread_create(&threads[i], NULL, worker_routine, &stats[i]) == 0) {
        stats[i].created = true;
        expected++;
    } else {
        stats[i].err_count += cfg->messages_per_thread;
        
    }
   
}

// Espera a que todos los hilos creados estén conectados y da la señal de arranque
pthread_mutex_lock(&g_gate.mtx);
while (g_gate.ready < expected) {
    pthread_cond_wait(&g_gate.cv, &g_gate.mtx);
}
double start_ms = now_ms();
g_gate.go = true;
pthread_cond_broadcast(&g_gate.cv);
pthread_mutex_unlock(&g_gate.mtx);

for (int i = 0; i < cfg->threads; i++) {
   if (stats[i].created)
       pthread_join(threads[i], NULL);
    
}

// Los productores terminaron los consumidores ya pueden salir cuando se vacie el log
atomic_store(&g_producers_done, true);

for (int i = 0; i < cfg->consumers; i++) {
   if (cstats[i].created)
       pthread_join(cthreads[i], NULL);
}

double last_end_ms = start_ms;
for (int i = 0; i < cfg->threads; i++) {
    if (stats[i].created && stats[i].end_ms > last_end_ms)
        last_end_ms = stats[i].end_ms;
}

double elapsed_total = last_end_ms - start_ms;
free(threads);
free(cthreads);

*out_start_ms = start_ms;
return elapsed_total;
}

// Calcula throughput 
static double measure_throughput(long ok_count, double total_ms)
{
    double secs = total_ms / 1000.0;
    if (secs <= 0.0 || ok_count <= 0)
        return 0.0;
    return (double)ok_count / secs;
}

// Calcula MB/s 
static double measure_mb_s(long ok_count, int payload_size, double total_ms)
{
    double secs = total_ms / 1000.0;
    if (secs <= 0.0 || ok_count <= 0)
        return 0.0;
    return ((double)ok_count * (double)payload_size) / 1000000.0 / secs;
}

// Calcula percentiles p50 y p99 de latencia 
static void measure_latency_p50_p99(const worker_stats_t *stats, int threads, double *out_p50, double *out_p99)
{
size_t total_samples = 0;
for (int i = 0; i < threads; i++) {
    total_samples += (size_t)stats[i].recorded_count;
}

if (total_samples == 0) {
    *out_p50 = 0.0;
    *out_p99 = 0.0;
    return;
}

double *all = malloc(total_samples * sizeof(double));
if (all == NULL) {
    *out_p50 = 0.0;
    *out_p99 = 0.0;
    return;
}

size_t idx = 0;
for (int i = 0; i < threads; i++) {
    for (int j = 0; j < stats[i].recorded_count; j++) {
        all[idx++] = stats[i].latencies_ms[j];
    }
}

qsort(all, total_samples, sizeof(double), cmp_double);

 size_t idx_p50 = (size_t)(0.50 * (double)(total_samples - 1));
 size_t idx_p99 = (size_t)(0.99 * (double)(total_samples - 1));

 *out_p50 = all[idx_p50];
 *out_p99 = all[idx_p99];
 
 free(all);
}

// Crea el topico 
static bool create_topic(const bench_cfg_t *cfg)
{
    int fd = proto_connect(cfg->broker_host[0], cfg->broker_port[0]);
    if (fd < 0)
        return false;

    set_socket_timeouts(fd, cfg->timeout_ms);

    request_t req;
    response_t resp;
    memset(&req, 0, sizeof(req));
    req.op = PROTO_OP_TOPIC_CREATE;
    snprintf(req.topic, sizeof(req.topic), "%s", cfg->topic);
    req.partitions = cfg->partitions;
    req.replication_factor = cfg->replication;

    bool ok = (roundtrip(fd, &req, &resp) == 0 && resp.status == PROTO_STATUS_OK);
    if (!ok && resp.status != PROTO_STATUS_OK) {
        fprintf(stderr, "Broker: %s\n", resp.text_info);
    }
    close(fd);
    return ok;
}

// La creacion se propaga por MPI de forma asincrona espera a que todos los brokers
static bool wait_topic_visible(const bench_cfg_t *cfg)
{
    for (int b = 0; b < cfg->nbrokers; b++) {
        double deadline = now_ms() + 10000.0;
        bool seen = false;

        while (!seen && now_ms() < deadline) {
            int fd = proto_connect(cfg->broker_host[b], cfg->broker_port[b]);
            if (fd >= 0) {
                set_socket_timeouts(fd, cfg->timeout_ms);

                request_t req;
                response_t resp;
                memset(&req, 0, sizeof(req));
                req.op = PROTO_OP_TOPIC_DESCRIBE;
                snprintf(req.topic, sizeof(req.topic), "%s", cfg->topic);

                if (roundtrip(fd, &req, &resp) == 0 && resp.status == PROTO_STATUS_OK) {
                    seen = true;
                }
                close(fd);
            }

            if (!seen) {
                sleep_ms(50);
            }
        }

        if (!seen)
            return false;
    }

    sleep_ms(cfg->settle_ms);
    return true;
}

//Crea archivo CSV con los resultados 
static bool export_csv(const char *path, const bench_cfg_t *cfg, const bench_summary_t *sum, int rep)
{
 if (path == NULL || path[0] == '\0')
      return true;

    FILE *fp = fopen(path, "a");
    if (fp == NULL) {
        perror("fopen csv");
     return false;
    }

fseek(fp, 0, SEEK_END);
if (ftell(fp) == 0) {
fprintf(fp,
        "topic,threads,messages_per_thread,payload_size,acks,"
        "total_msgs,ok,err,total_ms,throughput_msg_s,avg_latency_ms,"
        "max_latency_ms,p50_ms,p99_ms,"
        "mb_s,consumers,consumed,consumer_msg_s,brokers,partitions,"
        "replication,hot_key_ratio,repetition,env,redirects,scenario\n");
}
fprintf(fp,
        "%s,%d,%d,%d,%d,%ld,%ld,%ld,%.3f,%.2f,%.3f,%.3f,%.3f,%.3f,"
        "%.3f,%d,%ld,%.2f,%d,%d,%d,%.2f,%d,%s,%ld,%s\n",
        cfg->topic,
        cfg->threads,
        cfg->messages_per_thread,
        cfg->payload_size,
        (int)cfg->acks,
        sum->total_msgs,
        sum->total_ok,
        sum->total_err,
        sum->total_ms,
        sum->throughput_msg_s,
        sum->avg_latency_ms,
        sum->max_latency_ms,
        sum->p50_ms,
        sum->p99_ms,
        sum->mb_s,
        cfg->consumers,
        sum->consumed,
        sum->consumer_msg_s,
        cfg->nbrokers,
        cfg->partitions,
        cfg->replication,
        cfg->hot_key_ratio,
        rep,
        cfg->env,
        sum->redirects,
        cfg->scenario);

fclose(fp);

return true;

}

int main(int argc, char **argv)
{
    
bench_cfg_t cfg;
if (!parse_bench_args(argc, argv, &cfg)) {
     print_usage(argv[0]);
    
     return EXIT_FAILURE;
    }

// Un broker que cierra el socket no debe matar el benchmark
signal(SIGPIPE, SIG_IGN);

double *tput_reps = calloc((size_t)cfg.repeat, sizeof(double));
if (tput_reps == NULL) {
     fprintf(stderr, "Error reservando memoria para las repeticiones\n");

     return EXIT_FAILURE;
    }

int exit_code = EXIT_SUCCESS;

for (int rep = 1; rep <= cfg.repeat; rep++) {

bench_cfg_t run_cfg = cfg;

if (cfg.repeat > 1) {
    if (cfg.create_topic) {
        snprintf(run_cfg.topic, sizeof(run_cfg.topic), "%.48s-r%d", cfg.topic, rep);
    }
    snprintf(run_cfg.group, sizeof(run_cfg.group), "%.48s-r%d", cfg.group, rep);
}

if (cfg.create_topic && !create_topic(&run_cfg)) {
     fprintf(stderr, "No se pudo crear el topico %s\n", run_cfg.topic);
     exit_code = EXIT_FAILURE;
     break;
    }

if (cfg.create_topic && !wait_topic_visible(&run_cfg)) {
     fprintf(stderr, "El topico %s no se propago a todos los brokers\n", run_cfg.topic);
     exit_code = EXIT_FAILURE;
     break;
    }

worker_stats_t *stats = calloc((size_t)cfg.threads, sizeof(worker_stats_t));
worker_stats_t *cstats = calloc((size_t)cfg.consumers + 1, sizeof(worker_stats_t));
if (stats == NULL || cstats == NULL) {
     fprintf(stderr, "Error reservando memoria para estadisticas\n");
     free(stats);
     free(cstats);
     exit_code = EXIT_FAILURE;
     break;
    }

for (int i = 0; i < cfg.threads; i++) {
      stats[i].latencies_ms = calloc((size_t)cfg.messages_per_thread, sizeof(double));
      if (stats[i].latencies_ms == NULL) {
          fprintf(stderr, "Aviso: sin memoria para las muestras de latencia del hilo %d\n", i);
      }
 }

double start_ms = 0.0;
double total_ms = run_scenario(&run_cfg, stats, cstats, &start_ms);

long total_ok = 0;
long total_err = 0;
long total_redirects = 0;
double sum_lat_ms = 0.0;
double max_lat_ms = 0.0;

for (int i = 0; i < cfg.threads; i++) {
    total_ok += stats[i].ok_count;
    total_err += stats[i].err_count;
    total_redirects += stats[i].redirects;
    sum_lat_ms += stats[i].total_latency_ms;
    if (stats[i].max_latency_ms > max_lat_ms) {
        max_lat_ms = stats[i].max_latency_ms;
    }
    
}

// Consumidores
long total_consumed = 0;
double last_msg_ms = 0.0;

for (int i = 0; i < cfg.consumers; i++) {
    total_consumed += cstats[i].consumed_count;
    total_err += cstats[i].err_count;
    if (cstats[i].last_msg_ms > last_msg_ms) {
        last_msg_ms = cstats[i].last_msg_ms;
    }
}

double consumer_ms = (last_msg_ms > start_ms) ? (last_msg_ms - start_ms) : 0.0;

double p50_ms = 0.0;
double p99_ms = 0.0;
measure_latency_p50_p99(stats, cfg.threads, &p50_ms, &p99_ms);

bench_summary_t sum = {
    .total_msgs = total_ok + total_err,
    .total_ok = total_ok,
    .total_err = total_err,
    .total_ms = total_ms,
    .throughput_msg_s = measure_throughput(total_ok, total_ms),
    .avg_latency_ms = (total_ok > 0) ? (sum_lat_ms / (double)total_ok) : 0.0,
    .max_latency_ms = max_lat_ms,
    .p50_ms = p50_ms,
    .p99_ms = p99_ms,
    .mb_s = measure_mb_s(total_ok, cfg.payload_size, total_ms),
    .consumed = total_consumed,
    .consumer_msg_s = measure_throughput(total_consumed, consumer_ms),
    .redirects = total_redirects,
};

printf("Resultados benchmark (repeticion %d/%d):\n", rep, cfg.repeat);
printf("  Hilos: %d | Mensajes/hilo: %d | Total: %ld (OK=%ld, ERR=%ld)\n",
        cfg.threads, cfg.messages_per_thread, sum.total_msgs, sum.total_ok, sum.total_err);
printf("  Tiempo total: %.2f ms (%.3f s)\n", sum.total_ms, sum.total_ms / 1000.0);
printf("  Throughput: %.2f msg/s | %.3f MB/s\n", sum.throughput_msg_s, sum.mb_s);
printf("  Latencia prom: %.3f ms | p50: %.3f ms | p99: %.3f ms | max: %.3f ms\n",
        sum.avg_latency_ms, sum.p50_ms, sum.p99_ms, sum.max_latency_ms);
printf("  Redirecciones al lider: %ld\n", sum.redirects);
if (cfg.acks == PROTO_ACKS_NONE) {
    printf("  (acks=0: la latencia es el tiempo de envio; las respuestas se leen con una ventana de %d)\n", BENCH_ACKS0_WINDOW);
}
if (cfg.consumers > 0) {
    printf("  Consumidores: %d | Consumidos: %ld | Throughput consumo: %.2f msg/s\n",
            cfg.consumers, sum.consumed, sum.consumer_msg_s);
}

tput_reps[rep - 1] = sum.throughput_msg_s;

bool csv_ok = export_csv(cfg.csv_path, &run_cfg, &sum, rep);

for (int i = 0; i < cfg.threads; i++) {
    free(stats[i].latencies_ms);
}
free(stats);
free(cstats);

if (!csv_ok) {
    exit_code = EXIT_FAILURE;
    break;
}

if (!(sum.total_err == 0 && sum.total_ok > 0)) {
    exit_code = EXIT_FAILURE;
}

}

if (cfg.repeat > 1) {
    printf("Mediana del throughput (%d repeticiones): %.2f msg/s\n",
            cfg.repeat, median_of(tput_reps, cfg.repeat));
}

free(tput_reps);

return exit_code;
}