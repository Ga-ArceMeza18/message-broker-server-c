// test_log_race.c - Prueba de escrituras concurrentes que detecta la carrera de -DSIN_PROTECCION

#define _POSIX_C_SOURCE 200809L

#include "partition_log.h"

#include <dirent.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define RACE_THREADS 8
#define RACE_APPENDS 10000
#define RACE_TOTAL (RACE_THREADS * RACE_APPENDS)
#define PATH_SIZE 512
#define DIR_SIZE 64

// Segmentos grandes (64 MiB) para que los 80 000 mensajes quepan en uno solo.
// Así no se cambia de segmento sin lock, que haría caer el programa en vez de
// mostrar la carrera de los offsets
#define RACE_SEGMENT_BYTES (64L * 1024 * 1024)

typedef struct {
    const char* name;
    bool (*run)(void);
} SimpleTest;

typedef struct {
    partition_log_t* log;
    int id;
} RaceArgs;

// Lo que se encontró al revisar el log
typedef struct {
    long next_offset; // lo que el log cree que escribió
    int records; // registros completos en disco
    int corrupt; // registros que no se pudieron leer (CRC o tamaño)
    int repeated; // offsets que aparecen más de una vez
    int missing; // offsets de 0 a RACE_TOTAL - 1 que no aparecen
    int out_of_order; // registros cuyo offset no es el anterior + 1
    int lost; // mensajes de productores que no están en disco
} RaceReport;

// Funciones privadas

// Crea un directorio temporal vacío para la prueba
static void make_temp_dir(char* out, size_t size) {
    snprintf(out, size, "/tmp/test_log_race_XXXXXX");

    if (mkdtemp(out) == NULL) {
        perror("mkdtemp");
        exit(EXIT_FAILURE);
    }
}

// Borra los archivos del directorio temporal y el directorio
static void remove_temp_dir(const char* dir) {
    DIR* d = opendir(dir);

    if (d != NULL) {
        struct dirent* entry;

        while ((entry = readdir(d)) != NULL) {
            if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
                continue;
            }

            char path[PATH_SIZE];
            snprintf(path, sizeof(path), "%s/%s", dir, entry->d_name);
            remove(path);
        }

        closedir(d);
    }

    rmdir(dir);
}

// Cada productor escribe "t<id> <n>" 
static void* race_worker(void* arg) {
    RaceArgs* args = arg;

    for (int i = 0; i < RACE_APPENDS; i++) {
        char text[32];
        snprintf(text, sizeof(text), "t%d %d", args->id, i);
        message_t msg;

        if (message_init(&msg, NULL, 0, text, (int)strlen(text)) == MESSAGE_OK) {
            long offset;
            log_append(args->log, &msg, &offset);
            message_destroy(&msg);
        }
    }

    return NULL;
}

// Carga un archivo completo en memoria. Devuelve NULL si falla
static unsigned char* read_file(const char* path, size_t* size) {
    FILE* file = fopen(path, "rb");

    if (file == NULL) {
        return NULL;
    }

    fseek(file, 0, SEEK_END);
    long length = ftell(file);
    fseek(file, 0, SEEK_SET);
    unsigned char* data = malloc(length > 0 ? (size_t)length : 1);

    if (data == NULL || (length > 0 && fread(data, 1, (size_t)length, file) != (size_t)length)) {
        free(data);
        fclose(file);
        return NULL;
    }

    fclose(file);
    *size = (size_t)length;
    return data;
}

// Recorre el segmento directo del disco
static bool scan_segment(const char* dir, RaceReport* report) {
    char path[PATH_SIZE];
    snprintf(path, sizeof(path), "%s/%020d.log", dir, 0);
    size_t size = 0;
    unsigned char* data = read_file(path, &size);

    if (data == NULL) {
        return false;
    }

    // Cuántas veces aparece cada offset y cada mensaje de cada productor
    int* offset_seen = calloc(RACE_TOTAL, sizeof(int));
    bool* message_seen = calloc(RACE_TOTAL, sizeof(bool));

    if (offset_seen == NULL || message_seen == NULL) {
        free(offset_seen);
        free(message_seen);
        free(data);
        return false;
    }

    size_t position = 0;
    long previous = -1;

    while (position < size) {
        message_t msg;
        size_t used = 0;

        // Si un registro está dañado no se sabe dónde empieza el siguiente
        if (message_deserialize(data + position, size - position, &msg, &used) != MESSAGE_OK) {
            report->corrupt++;
            break;
        }

        report->records++;

        if (msg.offset != previous + 1) {
            report->out_of_order++;
        }

        previous = msg.offset;

        if (msg.offset >= 0 && msg.offset < RACE_TOTAL) {
            offset_seen[msg.offset]++;
        }

        int id = -1;
        int seq = -1;
        char text[32] = {0};
        memcpy(text, msg.value, (size_t)msg.value_size < sizeof(text) - 1
            ? (size_t)msg.value_size : sizeof(text) - 1);

        if (sscanf(text, "t%d %d", &id, &seq) == 2 && id >= 0 && id < RACE_THREADS
            && seq >= 0 && seq < RACE_APPENDS) {
            message_seen[id * RACE_APPENDS + seq] = true;
        }

        message_destroy(&msg);
        position += used;
    }

    for (int i = 0; i < RACE_TOTAL; i++) {
        if (offset_seen[i] == 0) {
            report->missing++;
        } else if (offset_seen[i] > 1) {
            report->repeated += offset_seen[i] - 1;
        }

        if (!message_seen[i]) {
            report->lost++;
        }
    }

    free(offset_seen);
    free(message_seen);
    free(data);
    return true;
}

// Imprime los conteos para que la carrera quede como evidencia y no solo como FAIL
static void print_report(const RaceReport* r) {
    printf("  Mensajes enviados:      %d\n", RACE_TOTAL);
    printf("  next_offset del log:    %ld\n", r->next_offset);
    printf("  Registros en disco:     %d\n", r->records);
    printf("  Offsets repetidos:      %d\n", r->repeated);
    printf("  Offsets faltantes:      %d\n", r->missing);
    printf("  Fuera de orden:         %d\n", r->out_of_order);
    printf("  Registros corruptos:    %d\n", r->corrupt);
    printf("  Mensajes perdidos:      %d\n", r->lost);
}

// Pruebas

// Varios productores escriben a la vez en la misma partición. Con el lock los
// offsets en disco son 0, 1, 2, ... sin repetir ni saltar y no se pierde nada
static bool test_concurrent_offsets_on_disk(void) {
    char dir[DIR_SIZE];
    make_temp_dir(dir, sizeof(dir));
    partition_log_t* log;
    log_config_t config = {RACE_SEGMENT_BYTES, false, 0};

    if (log_open(&log, dir, &config) != LOG_OK || log_set_leader(log, 0) != LOG_OK) {
        remove_temp_dir(dir);
        return false;
    }

    pthread_t threads[RACE_THREADS];
    RaceArgs args[RACE_THREADS];

    for (int i = 0; i < RACE_THREADS; i++) {
        args[i] = (RaceArgs){log, i};
        pthread_create(&threads[i], NULL, race_worker, &args[i]);
    }

    for (int i = 0; i < RACE_THREADS; i++) {
        pthread_join(threads[i], NULL);
    }

    RaceReport report = {0};
    report.next_offset = log_next_offset(log);
    log_flush(log);
    bool scanned = scan_segment(dir, &report);

    log_destroy(log);
    remove_temp_dir(dir);
    print_report(&report);

    return scanned && report.next_offset == RACE_TOTAL && report.records == RACE_TOTAL
        && report.repeated == 0 && report.missing == 0 && report.out_of_order == 0
        && report.corrupt == 0 && report.lost == 0;
}

int main(void) {
    SimpleTest tests[] = {
        {"Escrituras concurrentes: offsets en disco sin repetir ni saltar", test_concurrent_offsets_on_disk}
    };

    int total = sizeof(tests) / sizeof(tests[0]);
    int passed = 0;

    printf("================================\n");
#ifdef SIN_PROTECCION
    printf("  CARRERA EN EL LOG (SIN_PROTECCION)\n");
#else
    printf("  CARRERA EN EL LOG (con lock)\n");
#endif
    printf("================================\n\n");

    for (int i = 0; i < total; i++) {
        bool ok = tests[i].run();
        printf("[%s] %s\n", ok ? "OK" : "FAIL", tests[i].name);

        if (ok) {
            passed++;
        }
    }

    printf("\n================================\n");
    printf("Pruebas de carrera en el log: %d/%d aprobadas\n", passed, total);

    return passed == total ? EXIT_SUCCESS : EXIT_FAILURE;
}
