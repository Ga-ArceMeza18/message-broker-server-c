#define _GNU_SOURCE

#include "protocol.h"

#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <time.h>
#include <limits.h>

// Parametros enviables desde la linea de comandos
typedef struct {

    char host[128];
    int port;
    int base_port;
    char cmd[64];
    char topic[PROTO_MAX_TOPIC_LEN];
    char group[PROTO_MAX_GROUP_LEN];
    char key[PROTO_MAX_KEY_LEN];
    char value[PROTO_MAX_PAYLOAD + 1];
    bool has_value;
    int partitions;
    int replication_factor;
    long retention_bytes;
    int broker_id;
    int partition_id;
    long offset;
    proto_acks_t acks;
    bool from_beginning;
} 
cli_opts_t;

// Estado de una particion asignada al consumidor.
typedef struct {
    int partition_id;
    long next_offset;
    bool from_beginning;
} consumer_partition_t;

static volatile sig_atomic_t consumer_running = 1;

// Solicita la finalizacion ordenada del consumidor.
static void stop_consumer(int sig) {
    (void)sig;
    consumer_running = 0;
}

// Muestra el uso basico de las banderas 
static void print_usage(const char *prog)
{
fprintf(stderr,
        "Uso: %s [--host <host>] [--port <puerto>] [--base-port <puerto>] <comando> [opciones]\n"
        "Comandos:\n"
        "  topic-create    --topic <nombre> --partitions <n> --replication <n> [--retention <bytes>]\n"
        "  topic-list\n"
        "  topic-describe  --topic <nombre>\n"
        "  produce         --topic <nombre> [--key <k>] [--value <texto>] [--acks 0|1|all]\n"
        "                  Sin --value, lee un mensaje por linea desde stdin.\n"
        "  consume         --topic <nombre> --group <grupo> [--from-beginning]\n"
        "                  Consumo continuo con asignaciones y offsets automaticos.\n"
        "  --from-beginning: consume desde el primer offset disponible si el grupo no tiene offsets confirmados.\n"
        "  consume-join    --topic <nombre> --group <grupo> [--from-beginning]\n"
        "  consume-fetch   --topic <nombre> --group <grupo> [--partition <id>] [--offset <n>]\n"
        "  consume-commit  --topic <nombre> --group <grupo> --partition <id> --offset <n>\n"
        "  consume-session --topic <nombre> --group <grupo> [--partition <id>] [--offset <n>] [--from-beginning]\n"
        "                  Sin --partition, consume las particiones asignadas automaticamente.\n"
        "  group-describe  --topic <nombre> --group <grupo>\n"
        "  broker-pause    --broker-id <id>\n"
        "  broker-resume   --broker-id <id>\n"
        "  shutdown\n",
        prog);
}


static bool parse_acks(const char *s, proto_acks_t *out)
{
    if (strcmp(s, "0") == 0) { // Si es "0", no requiere confirmación
        *out = PROTO_ACKS_NONE;
    return true;
    }
    if (strcmp(s, "1") == 0) { // Si es "1", requiere confirmación del líder
        *out = PROTO_ACKS_LEADER;
    return true;
    }
    if (strcmp(s, "all") == 0 || strcmp(s, "-1") == 0) { // Si es "all" o "-1", requiere confirmación de todas
        *out = PROTO_ACKS_ALL;
    return true;
    }


    return false;
}

// Convierte una cadena a int
static bool parse_int_arg(const char *s, int *out)
{
if (s == NULL || s[0] == '\0')
return false;

char *end = NULL;
long v = strtol(s, &end, 10);
if (*end != '\0')
return false;
*out = (int)v;

return true;
}

// Convierte una cadena a long 
static bool parse_long_arg(const char *s, long *out)
{
if (s == NULL || s[0] == '\0')
return false;

char *end = NULL;
long v = strtol(s, &end, 10);
if (*end != '\0')
return false;
*out = v;

return true;
}


static bool parse_args(int argc, char **argv, cli_opts_t *opts)
{
memset(opts, 0, sizeof(*opts));
snprintf(opts->host, sizeof(opts->host), "127.0.0.1");
opts->port = 9092;
opts->base_port = 9000;
opts->acks = PROTO_ACKS_LEADER;
opts->partition_id = -1;
opts->offset = -1L;
opts->broker_id = -1;

for (int i = 1; i < argc; i++) {
    const char *arg = argv[i];

if (strcmp(arg, "--host") == 0 && i + 1 < argc) {
    snprintf(opts->host, sizeof(opts->host), "%s", argv[++i]);
} else if (strcmp(arg, "--port") == 0 && i + 1 < argc) {
    if (!parse_int_arg(argv[++i], &opts->port))
        return false;
} else if (strcmp(arg, "--base-port") == 0 && i + 1 < argc) {
    if (!parse_int_arg(argv[++i], &opts->base_port) ||
        opts->base_port <= 0 || opts->base_port > 65535) {
        return false;
    }
} else if (strcmp(arg, "--topic") == 0 && i + 1 < argc) {
    snprintf(opts->topic, sizeof(opts->topic), "%s", argv[++i]);
} else if (strcmp(arg, "--group") == 0 && i + 1 < argc) {
    snprintf(opts->group, sizeof(opts->group), "%s", argv[++i]);
} else if (strcmp(arg, "--key") == 0 && i + 1 < argc) {
    snprintf(opts->key, sizeof(opts->key), "%s", argv[++i]);
} else if (strcmp(arg, "--value") == 0 && i + 1 < argc) {
    const char *value = argv[++i];

    if (strlen(value) == 0 || strlen(value) > PROTO_MAX_PAYLOAD) {
        fprintf(stderr, "Error: --value debe contener entre 1 y %d bytes\n", PROTO_MAX_PAYLOAD);
        return false;
    }

    snprintf(opts->value, sizeof(opts->value), "%s", value);
    opts->has_value = true;

} else if (strcmp(arg, "--partitions") == 0 && i + 1 < argc) {
    if (!parse_int_arg(argv[++i], &opts->partitions))
        return false;

} else if (strcmp(arg, "--replication") == 0 && i + 1 < argc) {
    if (!parse_int_arg(argv[++i], &opts->replication_factor))
        return false;

} else if (strcmp(arg, "--broker-id") == 0 && i + 1 < argc) {
    if (!parse_int_arg(argv[++i], &opts->broker_id))
        return false;

} else if (strcmp(arg, "--partition") == 0 && i + 1 < argc) {
    if (!parse_int_arg(argv[++i], &opts->partition_id))
        return false;

} else if (strcmp(arg, "--retention") == 0 && i + 1 < argc) {
    if (!parse_long_arg(argv[++i], &opts->retention_bytes) || opts->retention_bytes < 0)
        return false;

} else if (strcmp(arg, "--offset") == 0 && i + 1 < argc) {
    if (!parse_long_arg(argv[++i], &opts->offset))
        return false;

} else if (strcmp(arg, "--acks") == 0 && i + 1 < argc) {
    if (!parse_acks(argv[++i], &opts->acks))
        return false;

} else if (strcmp(arg, "--from-beginning") == 0) {
    opts->from_beginning = true;
} else if (arg[0] == '-') {
    return false;

} else if (opts->cmd[0] == '\0') {
    snprintf(opts->cmd, sizeof(opts->cmd), "%s", arg);

} else {
    return false;

}

  }

    return opts->cmd[0] != '\0';
}

// Asigna el codigo de operacion proto_op_t segun el nombre del comando
static bool map_command_op(const char *cmd, proto_op_t *out_op)
{
if (strcmp(cmd, "topic-create") == 0) 
    *out_op = PROTO_OP_TOPIC_CREATE;

    else if (strcmp(cmd, "topic-list") == 0)
    *out_op = PROTO_OP_TOPIC_LIST;

    else if (strcmp(cmd, "topic-describe") == 0)
    *out_op = PROTO_OP_TOPIC_DESCRIBE;
        
    else if (strcmp(cmd, "produce") == 0)
    *out_op = PROTO_OP_PRODUCE;

    else if (strcmp(cmd, "consume-join") == 0)
    *out_op = PROTO_OP_CONSUME_JOIN;

    else if (strcmp(cmd, "consume-fetch") == 0)
    *out_op = PROTO_OP_CONSUME_FETCH;

    else if (strcmp(cmd, "consume-commit") == 0)
    *out_op = PROTO_OP_CONSUME_COMMIT;

    else if (strcmp(cmd, "group-describe") == 0)
    *out_op = PROTO_OP_GROUP_DESCRIBE;
        
    else if (strcmp(cmd, "broker-pause") == 0)
    *out_op = PROTO_OP_BROKER_PAUSE;

    else if (strcmp(cmd, "broker-resume") == 0)
    *out_op = PROTO_OP_BROKER_RESUME;

    else if (strcmp(cmd, "shutdown") == 0)
    *out_op = PROTO_OP_SHUTDOWN;

 else

    return false;

 return true;
}

// Arma y valida la estructura request_t a partir de las opciones
static bool build_request(const cli_opts_t *opts, request_t *req)
{
memset(req, 0, sizeof(*req));

if (!map_command_op(opts->cmd, &req->op)) {
    fprintf(stderr, "Comando desconocido: %s\n", opts->cmd);
    return false;
}

    snprintf(req->topic, sizeof(req->topic), "%s", opts->topic);
    snprintf(req->group, sizeof(req->group), "%s", opts->group);
    snprintf(req->key, sizeof(req->key), "%s", opts->key);

    req->partitions = opts->partitions;
    req->replication_factor = opts->replication_factor;
    req->retention_bytes = opts->retention_bytes;
    req->broker_id = opts->broker_id;
    req->partition_id = opts->partition_id;
    req->offset = opts->offset;
    req->acks = opts->acks;
    req->from_beginning = opts->from_beginning;

size_t vlen = strlen(opts->value);
if (vlen > PROTO_MAX_PAYLOAD) {
    fprintf(stderr, "Error: --value excede %d bytes\n", PROTO_MAX_PAYLOAD);
    return false;
}

req->value_len = vlen;
if (vlen > 0) {
    memcpy(req->value, opts->value, vlen);
}

if (!validate_request(req)) {
    fprintf(stderr, "Comandos invalidos para el comando '%s'\n", opts->cmd);
   
    return false;
}

   
return true;
}

// Imprime los campos de la respuesta recibida del broker 
static void print_response(const response_t *resp)
{
    printf("status=%d (%s) partition=%d offset=%ld\n",
        resp->status,
        resp->status == PROTO_STATUS_OK ? "OK" : "ERR",
        resp->partition_id,
        resp->offset);

    if (resp->text_info[0] != '\0') {
    
    printf("info: %s\n", resp->text_info);
    }

    if (resp->data_len > 0) {
    printf("payload (%zu bytes): ", resp->data_len);
    for (size_t i = 0; i < resp->data_len; i++) {
        unsigned char c = resp->payload[i];
        putchar(isprint(c) ? (int)c : '.');
        }

        putchar('\n');

    }
}

// Consulta el broker lider para una solicitud de produccion.
static int find_produce_leader(int fd, const request_t *req) {
    request_t route = *req;
    response_t resp = {0};

    route.op = PROTO_OP_PRODUCE_ROUTE;
    route.value_len = 0;
    route.acks = PROTO_ACKS_LEADER;

    if (proto_send_request(fd, &route) != 0 ||
        proto_recv_response(fd, &resp) != 0) {
        fprintf(stderr, "Error consultando el lider\n");
        return -1;
    }

    if (resp.status != PROTO_STATUS_OK) {
        print_response(&resp);
        return -1;
    }

    int leader = -1;

    if (sscanf(resp.text_info, "Leader: %d", &leader) != 1 || leader < 0) {
        fprintf(stderr, "Respuesta de lider invalida\n");
        return -1;
    }

    return leader;
}

// Envia un mensaje al broker correspondiente.
static int produce_message(int *fd, int *current_port, const cli_opts_t *opts, request_t *req, const char *value, size_t len) {
    if (len == 0 || len > PROTO_MAX_PAYLOAD) {
        fprintf(stderr, "Tamano de mensaje invalido\n");
        return -1;
    }

    req->value_len = len;
    memcpy(req->value, value, len);

    for (int attempt = 0; attempt < 16; attempt++) {
        int leader = -1;

        if (req->acks == PROTO_ACKS_NONE) {
            leader = find_produce_leader(*fd, req);

            if (leader < 0) {
                return -1;
            }

            if (leader > 65535 - opts->base_port) {
                return -1;
            }

            int target_port = opts->base_port + leader;

            if (target_port != *current_port) {
                close(*fd);
                *fd = proto_connect(opts->host, target_port);

                if (*fd < 0) {
                    perror("proto_connect");
                    return -1;
                }

                *current_port = target_port;
            }
        }

        if (proto_send_request(*fd, req) != 0) {
            fprintf(stderr, "Error enviando mensaje al broker\n");
            return -1;
        }

        // acks=0 no espera confirmacion del servidor.
        if (req->acks == PROTO_ACKS_NONE) {
            printf("Mensaje enviado sin confirmacion (acks=0)\n");
            return 0;
        }

        response_t resp = {0};

        if (proto_recv_response(*fd, &resp) != 0) {
            fprintf(stderr, "Error recibiendo respuesta del broker\n");
            return -1;
        }

        if (resp.status == PROTO_STATUS_OK) {
            print_response(&resp);
            return 0;
        }

        int partition_id;

        if (sscanf(resp.text_info, "Partition %d is led by broker %d", &partition_id, &leader) != 2) {
            print_response(&resp);
            return -1;
        }

        if (leader < 0 || leader > 65535 - opts->base_port) {
            return -1;
        }

        int target_port = opts->base_port + leader;

        if (target_port == *current_port) {
            print_response(&resp);
            return -1;
        }

        close(*fd);
        *fd = proto_connect(opts->host, target_port);

        if (*fd < 0) {
            perror("proto_connect");
            return -1;
        }

        *current_port = target_port;
    }

    fprintf(stderr, "Demasiadas redirecciones\n");
    return -1;
}

// Ejecuta la produccion de un mensaje o de varias lineas desde stdin.
static int run_producer(int *fd, const cli_opts_t *opts) {
    int current_port = opts->port;

    if (opts->topic[0] == '\0') {
        fprintf(stderr, "Se requiere --topic\n");
        return -1;
    }

    request_t req;

    if (!build_request(opts, &req)) {
        return -1;
    }

    // Produccion de un solo mensaje.
    if (opts->has_value) {
        return produce_message(fd, &current_port, opts, &req, opts->value, strlen(opts->value));
    }

    // Produccion de un mensaje por cada linea de stdin.
    char *line = NULL;
    size_t capacity = 0;
    ssize_t len;
    int result = 0;

    if (isatty(STDIN_FILENO)) {
        printf("Ingrese un mensaje por linea. Ctrl+D para finalizar.\n");
    }

    while ((len = getline(&line, &capacity, stdin)) != -1) {
        // Eliminar los saltos de linea.
        while (len > 0 && (line[len - 1] == '\n' || line[len - 1] == '\r')) {
            line[--len] = '\0';
        }

        if (len == 0) {
            continue;
        }

        if (len > PROTO_MAX_PAYLOAD) {
            fprintf(stderr, "Error: el mensaje excede %d bytes\n", PROTO_MAX_PAYLOAD);
            result = -1;
            continue;
        }

        if (produce_message(fd, &current_port, opts, &req, line, (size_t)len) != 0) {
            result = -1;
            break;
        }
    }

    if (ferror(stdin)) {
        fprintf(stderr, "Error leyendo stdin\n");
        result = -1;
    }

    free(line);

    return result;
}

// Establece una conexion con el coordinador de grupos.
static int connect_group_coordinator(const cli_opts_t *opts) {
    return proto_connect(opts->host, opts->base_port);
}


// Obtiene la siguiente particion asignada y su offset confirmado.
static int get_assigned_partition(int fd, const cli_opts_t *opts, int member_id, int start, int *partition_id, long *generation, long *committed) {
    request_t req = {0};
    response_t resp = {0};

    req.op = PROTO_OP_CONSUME_ASSIGNMENT;
    req.member_id = member_id;
    req.partition_id = start;
    req.acks = PROTO_ACKS_LEADER;

    snprintf(req.topic, sizeof(req.topic), "%s", opts->topic);
    snprintf(req.group, sizeof(req.group), "%s", opts->group);

    if (proto_send_request(fd, &req) != 0 || proto_recv_response(fd, &resp) != 0) {
        fprintf(stderr, "Error consultando asignaciones\n");
        return -1;
    }

    if (resp.status != PROTO_STATUS_OK) {
        print_response(&resp);
        return -1;
    }

    *partition_id = resp.partition_id;
    *generation = resp.offset;
    *committed = -1;

    if (resp.partition_id >= 0) {
        int partition;
        int gen;

        if (sscanf(resp.text_info, "Assigned partition %d; generation=%d; committed=%ld", &partition, &gen, committed) != 3) {
            fprintf(stderr, "Respuesta de asignacion invalida\n");
            return -1;
        }

        if (partition != *partition_id || gen != *generation || *committed < -1) {
            return -1;
        }
    }

    return 0;
}

// Recupera las particiones asignadas y sus posiciones de consumo.
static int load_consumer_partitions(int fd, const cli_opts_t *opts, int member_id, consumer_partition_t **partitions, int *count, long *generation) {
    int capacity = 8;
    int start = 0;

    *count = 0;
    *generation = -1;

    *partitions = malloc((size_t)capacity * sizeof(**partitions));

    if (!*partitions) {
        return -1;
    }

    for (;;) {
        int partition_id;
        long current_generation;
        long committed;

        if (get_assigned_partition(fd, opts, member_id, start, &partition_id, &current_generation, &committed) != 0) {
            goto fail;
        }

        if (*generation < 0) {
            *generation = current_generation;
        }

        // El grupo cambio mientras recuperabamos sus asignaciones.
        if (current_generation != *generation) {
            free(*partitions);

            *partitions = NULL;
            *count = 0;

            return 1;
        }

        if (partition_id < 0) {
            break;
        }

        if (partition_id < start || partition_id == INT_MAX || committed == LONG_MAX) {
            goto fail;
        }

        if (*count == capacity) {
            if (capacity > INT_MAX / 2) {
                goto fail;
            }

            capacity *= 2;

            consumer_partition_t *new_partitions = realloc(*partitions, (size_t)capacity * sizeof(**partitions));

            if (!new_partitions) {
                goto fail;
            }

            *partitions = new_partitions;
        }

        consumer_partition_t *partition = &(*partitions)[*count];

        // Los offsets confirmados tienen prioridad sobre --from-beginning.
        partition->partition_id = partition_id;
        partition->from_beginning = committed < 0;
        partition->next_offset = committed < 0 ? 0 : committed + 1;

        (*count)++;
        start = partition_id + 1;
    }

    return 0;

fail:
    free(*partitions);
    *partitions = NULL;
    *count = 0;

    return -1;
}

// Comprueba la generacion y actualiza las asignaciones si cambiaron.
static int refresh_consumer_partitions(int fd, const cli_opts_t *opts, int member_id, consumer_partition_t **partitions, int *count, long *generation) {
    int partition_id;
    long current_generation;
    long committed;

    if (get_assigned_partition(fd, opts, member_id, 0, &partition_id, &current_generation, &committed) != 0) {
        return -1;
    }

    // Las asignaciones actuales siguen siendo validas.
    if (current_generation == *generation) {
        return 0;
    }

    consumer_partition_t *new_partitions = NULL;
    int new_count = 0;
    long new_generation;

    int rc = load_consumer_partitions(fd, opts, member_id, &new_partitions, &new_count, &new_generation);

    if (rc != 0) {
        return rc;
    }

    if (*generation >= 0) {
        printf("\nRebalanceo detectado: generacion %ld -> %ld\n", *generation, new_generation);
    }

    free(*partitions);

    *partitions = new_partitions;
    *count = new_count;
    *generation = new_generation;

    printf("Generacion: %ld\n", *generation);
    printf("Particiones asignadas: %d\n", *count);

    for (int i = 0; i < *count; i++) {
        consumer_partition_t *partition = &(*partitions)[i];

        if (partition->from_beginning) {
            printf("Particion %d: desde el primer offset disponible\n", partition->partition_id);
        } else {
            printf("Particion %d: desde offset %ld\n", partition->partition_id, partition->next_offset);
        }
    }

    fflush(stdout);

    return 0;
}

// Solicita un mensaje al coordinador y sigue la redireccion al lider.
static int fetch_assigned_message(int fd, const cli_opts_t *opts, const request_t *request, response_t *response) {
    if (proto_send_request(fd, request) != 0 || proto_recv_response(fd, response) != 0) {
        return -1;
    }

    if (response->status == PROTO_STATUS_OK) {
        return 0;
    }

    int partition_id;
    int leader;

    if (sscanf(response->text_info, "Partition %d is led by broker %d", &partition_id, &leader) != 2) {
        return 0;
    }

    request_t remote_request = *request;

    // La asignacion ya fue comprobada por el coordinador.
    remote_request.group[0] = '\0';
    remote_request.member_id = 0;

    for (int attempt = 0; attempt < 16; attempt++) {
        if (partition_id != request->partition_id ||
            leader < 0 || leader > 65535 - opts->base_port) {
            return -1;
        }

        int remote_fd = proto_connect(opts->host, opts->base_port + leader);

        if (remote_fd < 0) {
            perror("proto_connect");
            return -1;
        }

        int rc = proto_send_request(remote_fd, &remote_request);

        if (rc == 0) {
            rc = proto_recv_response(remote_fd, response);
        }

        close(remote_fd);

        if (rc != 0) {
            return -1;
        }

        if (response->status == PROTO_STATUS_OK) {
            return 0;
        }

        if (sscanf(response->text_info, "Partition %d is led by broker %d", &partition_id, &leader) != 2) {
            return 0;
        }
    }

    fprintf(stderr, "Demasiadas redirecciones durante FETCH\n");
    return -1;
}

// Consume y confirma un mensaje de una particion asignada.
static int consume_partition(int fd, const cli_opts_t *opts, int member_id, int partition_id) {
    request_t req = {0};
    response_t resp = {0};

    req.op = PROTO_OP_CONSUME_FETCH;
    req.member_id = member_id;
    req.partition_id = partition_id;
    req.offset = opts->offset;
    req.from_beginning = opts->from_beginning;
    req.acks = PROTO_ACKS_LEADER;

    snprintf(req.topic, sizeof(req.topic), "%s", opts->topic);
    snprintf(req.group, sizeof(req.group), "%s", opts->group);

    if (fetch_assigned_message(fd, opts, &req, &resp) != 0) {
        fprintf(stderr, "Error durante FETCH\n");
        return -1;
    }

    print_response(&resp);

    if (resp.status != PROTO_STATUS_OK) {
        return -1;
    }

    if (resp.data_len == 0) {
        printf("No hay mensaje para confirmar\n");
        return 0;
    }

    req.op = PROTO_OP_CONSUME_COMMIT;
    req.offset = resp.offset;
    req.from_beginning = false;

    if (proto_send_request(fd, &req) != 0 || proto_recv_response(fd, &resp) != 0) {
        fprintf(stderr, "Error durante COMMIT\n");
        return -1;
    }

    print_response(&resp);

    return resp.status == PROTO_STATUS_OK ? 0 : -1;
}

// Lee y confirma el siguiente mensaje de una particion.
static int poll_consumer_partition(int fd, const cli_opts_t *opts, int member_id, consumer_partition_t *partition, long generation) {
    request_t req = {0};
    response_t resp = {0};

    req.op = PROTO_OP_CONSUME_FETCH;
    req.member_id = member_id;
    req.broker_id = (int)generation;
    req.partition_id = partition->partition_id;
    req.offset = partition->next_offset;
    req.from_beginning = partition->from_beginning;
    req.acks = PROTO_ACKS_LEADER;

    snprintf(req.topic, sizeof(req.topic), "%s", opts->topic);
    snprintf(req.group, sizeof(req.group), "%s", opts->group);

    if (fetch_assigned_message(fd, opts, &req, &resp) != 0) {
        fprintf(stderr, "Error durante FETCH\n");
        return -1;
    }

    if (resp.status == PROTO_STATUS_REBALANCE) {
        return 2;
    }

    if (resp.status != PROTO_STATUS_OK) {
        print_response(&resp);
        return -1;
    }

    // No existen mensajes nuevos.
    if (resp.data_len == 0) {
        return 0;
    }

    if (resp.offset < 0 || resp.offset == LONG_MAX ||
        resp.partition_id != partition->partition_id) {
        fprintf(stderr, "Respuesta FETCH invalida\n");
        return -1;
    }

    // Comprobar que la asignacion no cambio durante la lectura.
    int assigned_partition;
    long current_generation;
    long committed;

    if (get_assigned_partition(fd, opts, member_id, partition->partition_id, &assigned_partition, &current_generation, &committed) != 0) {
        return -1;
    }

    if (current_generation != generation ||
        assigned_partition != partition->partition_id) {
        return 2;
    }

    long fetched_offset = resp.offset;

    // Mostrar el mensaje recibido.
    printf("[particion %d, offset %ld] ", partition->partition_id, fetched_offset);

    fwrite(resp.payload, 1, resp.data_len, stdout);
    putchar('\n');

    if (fflush(stdout) != 0 || ferror(stdout)) {
        return -1;
    }

    // Confirmar el mensaje con el coordinador.
    req.op = PROTO_OP_CONSUME_COMMIT;
    req.offset = fetched_offset;
    req.from_beginning = false;

    if (proto_send_request(fd, &req) != 0 || proto_recv_response(fd, &resp) != 0) {
        fprintf(stderr, "Error durante COMMIT\n");
        return -1;
    }

    if (resp.status == PROTO_STATUS_REBALANCE) {
        return 2;
    }

    if (resp.status != PROTO_STATUS_OK) {
        print_response(&resp);
        return -1;
    }

    // Avanzar solamente despues de confirmar el mensaje.
    partition->next_offset = fetched_offset + 1;
    partition->from_beginning = false;

    return 1;
}

// Ejecuta una sesion de consumo utilizando las asignaciones del grupo.
static int run_consume_session(int fd, const cli_opts_t *opts) {
    if (opts->topic[0] == '\0' || opts->group[0] == '\0') {
        fprintf(stderr, "Se requieren --topic y --group\n");
        return -1;
    }

    request_t req = {0};
    response_t resp = {0};

    req.op = PROTO_OP_CONSUME_JOIN;
    req.acks = PROTO_ACKS_LEADER;

    snprintf(req.topic, sizeof(req.topic), "%s", opts->topic);
    snprintf(req.group, sizeof(req.group), "%s", opts->group);

    if (proto_send_request(fd, &req) != 0 || proto_recv_response(fd, &resp) != 0) {
        fprintf(stderr, "Error durante JOIN\n");
        return -1;
    }

    print_response(&resp);

    if (resp.status != PROTO_STATUS_OK || resp.member_id <= 0) {
        return -1;
    }

    int member_id = resp.member_id;

    // Conservar el consumo manual de una particion.
    if (opts->partition_id >= 0) {
        return consume_partition(fd, opts, member_id, opts->partition_id);
    }

    // Consultar y consumir automaticamente las particiones asignadas.
    int start = 0;
    int partition_id;
    long generation;
    long committed;
    long initial_generation = -1;
    int assigned_count = 0;

    for (;;) {
        if (get_assigned_partition(fd, opts, member_id, start, &partition_id, &generation, &committed) != 0) {
            return -1;
        }

        if (initial_generation < 0) {
            initial_generation = generation;
        }

        if (generation != initial_generation) {
            fprintf(stderr, "La asignacion del grupo ha cambiado\n");
            return -1;
        }

        if (partition_id < 0) {
            break;
        }

        printf("Particion asignada: %d (generacion %ld)\n", partition_id, generation);

        if (consume_partition(fd, opts, member_id, partition_id) != 0) {
            return -1;
        }

        assigned_count++;
        start = partition_id + 1;
    }

    printf("Particiones asignadas procesadas: %d\n", assigned_count);

    return 0;
}

// Ejecuta un consumidor continuo hasta recibir una señal de finalizacion.
static int run_consumer(int fd, const cli_opts_t *opts) {
    if (opts->topic[0] == '\0' || opts->group[0] == '\0') {
        fprintf(stderr, "Se requieren --topic y --group\n");
        return -1;
    }

    if (opts->partition_id >= 0 || opts->offset >= 0) {
        fprintf(stderr, "consume utiliza asignaciones y offsets automaticos\n");
        return -1;
    }

    struct sigaction action = {0};
    struct sigaction previous_action;

    action.sa_handler = stop_consumer;
    action.sa_flags = SA_RESTART;

    sigemptyset(&action.sa_mask);

    consumer_running = 1;

    if (sigaction(SIGINT, &action, &previous_action) != 0) {
        perror("sigaction");
        return -1;
    }

    request_t req = {0};
    response_t resp = {0};

    req.op = PROTO_OP_CONSUME_JOIN;
    req.acks = PROTO_ACKS_LEADER;

    snprintf(req.topic, sizeof(req.topic), "%s", opts->topic);
    snprintf(req.group, sizeof(req.group), "%s", opts->group);

    consumer_partition_t *partitions = NULL;
    int count = 0;
    long generation = -1;
    long total = 0;
    int result = -1;

    // Unirse al grupo.
    if (proto_send_request(fd, &req) != 0 || proto_recv_response(fd, &resp) != 0) {
        fprintf(stderr, "Error durante JOIN\n");
        goto done;
    }

    print_response(&resp);

    if (resp.status != PROTO_STATUS_OK || resp.member_id <= 0) {
        goto done;
    }

    int member_id = resp.member_id;

    printf("Consumiendo mensajes. Presione Ctrl+C para finalizar.\n");

    const struct timespec wait_time = {
        .tv_sec = 0,
        .tv_nsec = 200000000L
    };

    // Recorrer continuamente las particiones asignadas.
    while (consumer_running) {
        int rc = refresh_consumer_partitions(fd, opts, member_id, &partitions, &count, &generation);

        if (rc < 0) {
            goto done;
        }

        // El grupo cambio durante la consulta de asignaciones.
        if (rc == 1) {
            nanosleep(&wait_time, NULL);
            continue;
        }

        bool received = false;
        bool rebalance = false;

        for (int i = 0; i < count && consumer_running; i++) {
            rc = poll_consumer_partition(fd, opts, member_id, &partitions[i], generation);

            if (rc < 0) {
                goto done;
            }

            if (rc == 2) {
                rebalance = true;
                break;
            }

            if (rc == 1) {
                received = true;
                total++;
            }
        }

        // Volver a consultar las asignaciones inmediatamente.
        if (rebalance) {
            continue;
        }

        // Esperar cuando no existen mensajes o particiones asignadas.
        if (!received && consumer_running) {
            nanosleep(&wait_time, NULL);
        }
    }

    result = 0;

done:
    free(partitions);

    sigaction(SIGINT, &previous_action, NULL);

    printf("\nConsumidor finalizado. Mensajes confirmados: %ld\n", total);

    return result;
}

// Ejecuta una consulta descriptiva sobre un broker.
static int describe_request(const cli_opts_t *opts, int port, const request_t *request, response_t *response) {
    int fd = proto_connect(opts->host, port);

    if (fd < 0) {
        return -1;
    }

    int rc = proto_send_request(fd, request);

    if (rc == 0) {
        rc = proto_recv_response(fd, response);
    }

    close(fd);
    return rc;
}

// Obtiene las metricas de una particion siguiendo su lider.
static int describe_partition(const cli_opts_t *opts, int partition_id, response_t *response) {
    request_t req = {0};

    req.op = PROTO_OP_PARTITION_DESCRIBE;
    req.partition_id = partition_id;
    req.acks = PROTO_ACKS_LEADER;

    snprintf(req.topic, sizeof(req.topic), "%s", opts->topic);

    int port = opts->port;

    for (int attempt = 0; attempt < 16; attempt++) {
        if (describe_request(opts, port, &req, response) != 0) {
            return -1;
        }

        if (response->status == PROTO_STATUS_OK) {
            return response->partition_id == partition_id ? 0 : -1;
        }

        int partition;
        int leader;

        if (sscanf(response->text_info,
            "Partition %d is led by broker %d",
            &partition, &leader) != 2) {
            return -1;
        }

        if (partition != partition_id ||
            leader < 0 || leader > 65535 - opts->base_port) {
            return -1;
        }

        port = opts->base_port + leader;
    }

    return -1;
}

// Completa la descripcion con las metricas de cada particion.
static int print_description_details(const cli_opts_t *opts, const request_t *request, const response_t *response) {
    const char *field = strstr(response->text_info, "Partitions:");
    int partitions;

    if (!field || sscanf(field, "Partitions: %d", &partitions) != 1 ||
        partitions <= 0) {
        fprintf(stderr, "No se pudo obtener la cantidad de particiones\n");
        return -1;
    }

    int result = 0;

    if (request->op == PROTO_OP_TOPIC_DESCRIBE) {
        printf("\nPartition metrics:\n");

        for (int p = 0; p < partitions; p++) {
            response_t metrics = {0};

            if (describe_partition(opts, p, &metrics) != 0) {
                printf("Partition %d: metrics unavailable\n", p);
                result = -1;
                continue;
            }

            printf("%s\n", metrics.text_info);
        }

        return result;
    }

    printf("\nGroup offsets:\n");

    for (int p = 0; p < partitions; p++) {
        request_t req = *request;
        response_t group_info = {0};
        response_t metrics = {0};

        req.partition_id = p;

        // Consultar el offset confirmado desde el coordinador.
        if (describe_request(opts, opts->base_port, &req, &group_info) != 0 ||
            group_info.status != PROTO_STATUS_OK) {
            printf("Partition %d: group information unavailable\n", p);
            result = -1;
            continue;
        }

        long committed = group_info.offset;

        printf("%s", group_info.text_info);

        // Consultar el high watermark desde el lider.
        if (describe_partition(opts, p, &metrics) != 0) {
            printf(", lag=unavailable\n");
            result = -1;
            continue;
        }

        long hw = metrics.offset;

        if (committed < -1 || hw < 0) {
            printf(", lag=unavailable\n");
            result = -1;
            continue;
        }

        long lag = committed >= hw ? 0 : hw - committed - 1;

        printf(", high_watermark=%ld, lag=%ld\n", hw, lag);
    }

    return result;
}


int main(int argc, char **argv)
{
    cli_opts_t opts;
    if (!parse_args(argc, argv, &opts)) {
        print_usage(argv[0]);

        return EXIT_FAILURE;
    }

    if (strcmp(opts.cmd, "produce") == 0) {
        int fd = proto_connect(opts.host, opts.port);

        if (fd < 0) {
            perror("proto_connect");
            return EXIT_FAILURE;
        }

        int result = run_producer(&fd, &opts);

        if (fd >= 0) {
            close(fd);
        };

        return result == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
    }

    if (strcmp(opts.cmd, "consume") == 0) {
        int fd = connect_group_coordinator(&opts);

        if (fd < 0) {
            perror("connect_group_coordinator");
            return EXIT_FAILURE;
        }

        int result = run_consumer(fd, &opts);

        close(fd);

        return result == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
    }

    if (strcmp(opts.cmd, "consume-session") == 0) {
        int fd = connect_group_coordinator(&opts);

        if (fd < 0) {
            perror("connect_group_coordinator");
            return EXIT_FAILURE;
        }

        int result = run_consume_session(fd, &opts);
        close(fd);

        return result == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
    }

    request_t req;
    if (!build_request(&opts, &req)) {
        print_usage(argv[0]);

        return EXIT_FAILURE;
    }

    int fd;

    if (req.op == PROTO_OP_CONSUME_JOIN ||
        req.op == PROTO_OP_CONSUME_COMMIT ||
        req.op == PROTO_OP_GROUP_DESCRIBE ||
        (req.op == PROTO_OP_CONSUME_FETCH && req.group[0] != '\0')) {

        fd = connect_group_coordinator(&opts);

    } else {
        fd = proto_connect(opts.host, opts.port);
    }
    
    if (fd < 0) {
        perror("proto_connect");

        return EXIT_FAILURE;
    }

    if (proto_send_request(fd, &req) < 0) {
        fprintf(stderr, "Error enviando solicitud al broker\n");
        close(fd);

        return EXIT_FAILURE;
    }

    response_t resp;
    if (proto_recv_response(fd, &resp) < 0) {
        fprintf(stderr, "Error recibiendo respuesta del broker\n");
        close(fd);

        return EXIT_FAILURE;
    }

    close(fd);
    print_response(&resp);

    if (resp.status != PROTO_STATUS_OK) {
        return EXIT_FAILURE;
    }

    // Completar las operaciones descriptivas.
    if (req.op == PROTO_OP_TOPIC_DESCRIBE ||
        req.op == PROTO_OP_GROUP_DESCRIBE) {

        if (req.partition_id < 0) {
            return print_description_details(&opts, &req, &resp) == 0
                ? EXIT_SUCCESS : EXIT_FAILURE;
        }
    }

    return EXIT_SUCCESS;
}
