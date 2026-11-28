#define _POSIX_C_SOURCE 200809L

#include "cluster_metadata.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <unistd.h>
#include <inttypes.h>
#include <fcntl.h>
#include <limits.h>

#define INITIAL_CAPACITY 8
#define MD_PATH_MAX 1024
#define MD_FILENAME "metadata.dat"
#define MD_FORMAT_VERSION 1

/*
    HELPERS
*/

// helper: construct the path to the metadata file based on the storage path
static int metadata_path(const char *storage_path, const char *filename, char *out, size_t size) {
    if (!storage_path || storage_path[0] == '\0') {
        return -1;
    }

    int n = snprintf(out, size, "%s/%s", storage_path, filename);

    return (n < 0 || (size_t)n >= size) ? -1 : 0;
}

// helper: check if a partition has a specific replica rank
static int metadata_has_replica(const partition_t *partition, int rank) {
    for (int i = 0; i < partition->num_replicas; i++) {
        if (partition->replica_ranks[i] == rank) {
            return 1;
        }
    }

    return 0;
}

// helper: find a topic by name in the cluster metadata (assumes lock is held)
static topic_t *find_locked(const cluster_metadata_t *m, const char *name) {
    for (int i = 0; i < m->num_topics; i++)
        if (strcmp(m->topics[i]->name, name) == 0)
            return m->topics[i];
    return NULL;
}

// helper: validate the ISR array in a metadata update
static int validate_isr(const metadata_update_t *u) {
    if (!u || u->isr_count <= 0 || u->isr_count > MD_MAX_REPLICAS) {
        return -1;
    }

    for (int i = 0; i < u->isr_count; i++) {
        if (u->isr[i] < 0) {
            return -1;
        }

        for (int j = 0; j < i; j++) {
            if (u->isr[i] == u->isr[j]) {
                return -1;
            }
        }
    }

    return 0;
}

// helper: grow the topics array if needed (assumes lock is held)
static int grow_locked(cluster_metadata_t *m) {
    if (m->num_topics < m->topics_capacity) return 0;
    int new_cap = m->topics_capacity * 2;
    topic_t **tmp = realloc(m->topics, new_cap * sizeof(topic_t *));
    if (!tmp) return -1;
    m->topics = tmp;
    m->topics_capacity = new_cap;
    return 0;
}

// helper: create a topic and add it to the cluster metadata (assumes lock is held)
static int create_locked(cluster_metadata_t *m, const char *name,
                         int np, int rf, long retention, int num_brokers) {
    if (!name || np <= 0 || rf <= 0 || num_brokers <= 0) return -1;
    if (rf > num_brokers || rf > MD_MAX_REPLICAS)        return -1;
    if (strlen(name) >= MD_MAX_TOPIC_NAME)               return -1;
    if (find_locked(m, name))                            return -1;  // duplicado
    if (grow_locked(m) != 0)                             return -1;

    topic_t *t = topic_create(name, np, rf, retention);
    if (!t) return -1;

    for (int p = 0; p < np; p++) {
        partition_t *part = topic_get_partition(t, p);
        part->leader_rank = p % num_brokers;
        for (int r = 0; r < rf; r++) {
            part->replica_ranks[r] = (p + r) % num_brokers;
            part->isr_ranks[r]     = part->replica_ranks[r];  // ISR inicial = todas
        }
    }

    m->topics[m->num_topics++] = t;
    return 0;
}

/* 
    API pública
*/

// api: initialize the cluster metadata structure
int cluster_metadata_init(cluster_metadata_t *m) {
    if (!m) return -1;
    memset(m, 0, sizeof(*m));
    m->topics = calloc(INITIAL_CAPACITY, sizeof(topic_t *));
    if (!m->topics) return -1;
    m->topics_capacity = INITIAL_CAPACITY;
    if (pthread_rwlock_init(&m->lock, NULL) != 0) {
        free(m->topics);
        m->topics = NULL;
        return -1;
    }
    return 0;
}

// api: destroy the cluster metadata structure and free all resources
void cluster_metadata_destroy(cluster_metadata_t *m) {
    if (!m) return;
    for (int i = 0; i < m->num_topics; i++)
        topic_destroy(m->topics[i]);
    free(m->topics);
    m->topics = NULL;
    m->num_topics = m->topics_capacity = 0;
    pthread_rwlock_destroy(&m->lock);
}

// api: create a topic in the cluster metadata
int create_topic(cluster_metadata_t *m, const char *name, int num_partitions, int replication_factor, int num_brokers) {
    if (!m) return -1;
    pthread_rwlock_wrlock(&m->lock);
    int rc = create_locked(m, name, num_partitions, replication_factor, 0, num_brokers);
    if (rc == 0) m->version++;
    pthread_rwlock_unlock(&m->lock);
    return rc;
}

// api: find a topic by name in the cluster metadata
topic_t *find_topic(cluster_metadata_t *m, const char *name) {
    if (!m || !name) return NULL;
    pthread_rwlock_rdlock(&m->lock);
    topic_t *t = find_locked(m, name);
    pthread_rwlock_unlock(&m->lock);
    return t;
}

// api: apply a metadata update to the cluster metadata
int apply_update(cluster_metadata_t *m, const metadata_update_t *u) {
    if (!m || !u) return -1;

    // Validar que el nombre del tópico esté terminado correctamente.
    if (strnlen(u->topic, MD_MAX_TOPIC_NAME) >= MD_MAX_TOPIC_NAME) {
        return -1;
    }

    // Validar el tipo de actualización.
    if (u->type != MD_CREATE_TOPIC && u->type != MD_LEADER_CHANGE && u->type != MD_ISR_CHANGE) {
        return -1;
    }

    // Validar los datos específicos de cada actualización.
    if (u->type == MD_LEADER_CHANGE && u->leader_rank < 0) {
        return -1;
    }

    if (u->type == MD_ISR_CHANGE && validate_isr(u) != 0) {
        return -1;
    }

    pthread_rwlock_wrlock(&m->lock);

    if (u->version <= m->version) {       
        pthread_rwlock_unlock(&m->lock);
        return 1;
    }

    // No aplicar actualizaciones si falta una versión anterior.
    if (u->version != m->version + 1) {
        pthread_rwlock_unlock(&m->lock);
        return -1;
    }

    int rc = -1;
    switch (u->type) {
    case MD_CREATE_TOPIC:
        if (find_locked(m, u->topic)) {     
            rc = 0;
        } else {
            rc = create_locked(m, u->topic, u->num_partitions,
                               u->replication_factor, u->retention_bytes,
                               u->num_brokers);
        }
        break;

    case MD_LEADER_CHANGE: {
        topic_t *t = find_locked(m, u->topic);
        partition_t *p = t ? topic_get_partition(t, u->partition_id) : NULL;

        if (!p || !partition_is_replica(p, u->leader_rank)) {
            break;
        }

        // Validar el nuevo ISR cuando se incluye en la actualizacion.
        if (u->isr_count != 0) {
            if (validate_isr(u) != 0 || u->isr_count > p->num_replicas) {
                break;
            }

            bool valid = true;
            bool leader_in_isr = false;

            for (int i = 0; i < u->isr_count; i++) {
                if (!partition_is_replica(p, u->isr[i])) {
                    valid = false;
                    break;
                }

                if (u->isr[i] == u->leader_rank) {
                    leader_in_isr = true;
                }
            }

            if (!valid || !leader_in_isr) {
                break;
            }

            for (int i = 0; i < p->num_replicas; i++) {
                p->isr_ranks[i] = (i < u->isr_count) ? u->isr[i] : -1;
            }
        }
        
        p->leader_rank = u->leader_rank;
        rc = 0;

        break;
    }

    case MD_ISR_CHANGE: {
        topic_t *t = find_locked(m, u->topic);
        partition_t *p = t ? topic_get_partition(t, u->partition_id) : NULL;

        if (!p || u->isr_count <= 0 || u->isr_count > p->num_replicas) {
            break;
        }

        bool valid = true;
        bool leader_in_isr = false;

        for (int i = 0; i < u->isr_count; i++) {
            if (!partition_is_replica(p, u->isr[i])) {
                valid = false;
                break;
            }

            if (u->isr[i] == p->leader_rank) {
                leader_in_isr = true;
            }
        }

        if (!valid || !leader_in_isr) {
            break;
        }

        for (int i = 0; i < p->num_replicas; i++) {
            p->isr_ranks[i] = (i < u->isr_count) ? u->isr[i] : -1;
        }

        rc = 0;

        break;
    }
    }

    if (rc == 0) m->version = u->version;
    pthread_rwlock_unlock(&m->lock);
    return rc;
}

int cluster_metadata_save(cluster_metadata_t *m, const char *storage_path) {
    if (!m || !storage_path) {
        return -1;
    }

    char path[MD_PATH_MAX];
    char temp[MD_PATH_MAX];

    if (metadata_path(storage_path, MD_FILENAME, path, sizeof(path)) != 0 ||
        metadata_path(storage_path, MD_FILENAME ".XXXXXX", temp, sizeof(temp)) != 0) {
        return -1;
    }

    pthread_rwlock_rdlock(&m->lock);
    int fd = mkstemp(temp);

    if (fd < 0) {
        pthread_rwlock_unlock(&m->lock);
        return -1;
    }

    FILE *file = fdopen(fd, "w");

    if (!file) {
        close(fd);
        unlink(temp);
        pthread_rwlock_unlock(&m->lock);
        return -1;
    }

    int rc = 0;

    // Cabecera del archivo.
    if (fprintf(file, "MBMD %d %" PRIu64 " %d\n", MD_FORMAT_VERSION, m->version, m->num_topics) < 0) {
        rc = -1;
    }

    // Guardar todos los topicos.
    for (int i = 0; rc == 0 && i < m->num_topics; i++) {
        topic_t *topic = m->topics[i];

        if (fprintf(file, "%s %d %d %ld\n", topic->name, topic->num_partitions, topic->replication_factor, topic->retention_bytes) < 0) {
            rc = -1;
            break;
        }

        // Guardar las particiones del topico.
        for (int p = 0; rc == 0 && p < topic->num_partitions; p++) {
            partition_t *partition = &topic->partitions[p];

            if (fprintf(file, "%d %d", partition->partition_id, partition->leader_rank) < 0) {
                rc = -1;
                break;
            }

            // Guardar los brokers que almacenan la particion.
            for (int r = 0; rc == 0 && r < topic->replication_factor; r++) {
                if (fprintf(file, " %d", partition->replica_ranks[r]) < 0) {
                    rc = -1;
                }
            }

            // Guardar el conjunto ISR.
            for (int r = 0; rc == 0 && r < topic->replication_factor; r++) {
                if (fprintf(file, " %d", partition->isr_ranks[r]) < 0) {
                    rc = -1;
                }
            }

            if (rc == 0 && fprintf(file, "\n") < 0) {
                rc = -1;
            }
        }
    }

    // Garantizar que los datos lleguen al disco.
    if (rc == 0 && fflush(file) != 0) {
        rc = -1;
    }

    if (rc == 0 && fsync(fileno(file)) != 0) {
        rc = -1;
    }

    if (fclose(file) != 0) {
        rc = -1;
    }

    // Reemplazar atomicamente el archivo anterior.
    if (rc == 0 && rename(temp, path) != 0) {
        rc = -1;
    }

    if (rc == 0) {
        int dir_fd = open(storage_path, O_RDONLY);

        if (dir_fd < 0) {
            rc = -1;
        } else {
            if (fsync(dir_fd) != 0) {
                rc = -1;
            }

            close(dir_fd);
        }
    }

    if (rc != 0) {
        unlink(temp);
    }
    pthread_rwlock_unlock(&m->lock);

    return rc;
}

int cluster_metadata_load(cluster_metadata_t *m, const char *storage_path) {
    if (!m || !storage_path) {
        return -1;
    }

    char path[MD_PATH_MAX];

    if (metadata_path(storage_path, MD_FILENAME, path, sizeof(path)) != 0) {
        return -1;
    }

    FILE *file = fopen(path, "r");

    if (!file) {
        return errno == ENOENT ? 1 : -1;
    }

    // Recuperar inicialmente en una estructura temporal.
    cluster_metadata_t recovered;

    if (cluster_metadata_init(&recovered) != 0) {
        fclose(file);
        return -1;
    }

    char magic[5];
    int format;
    int num_topics;
    uint64_t version;
    int rc = -1;

    // Leer y validar la cabecera.
    if (fscanf(file, "%4s %d %" SCNu64 " %d", magic, &format, &version, &num_topics) != 4 ||
        strcmp(magic, "MBMD") != 0 ||
        format != MD_FORMAT_VERSION ||
        num_topics < 0) {
        goto done;
    }

    // Recuperar todos los topicos.
    for (int i = 0; i < num_topics; i++) {
        char name[MD_MAX_TOPIC_NAME];
        int np;
        int rf;
        long retention;

        if (fscanf(file, "%63s %d %d %ld", name, &np, &rf, &retention) != 4 ||
            np <= 0 || rf <= 0 || rf > MD_MAX_REPLICAS || retention < 0) {
            goto done;
        }

        if (find_locked(&recovered, name) != NULL ||
            recovered.topics_capacity > INT_MAX / 2 ||
            grow_locked(&recovered) != 0) {
            goto done;
        }

        topic_t *topic = topic_create(name, np, rf, retention);

        if (!topic) {
            goto done;
        }

        recovered.topics[recovered.num_topics++] = topic;

        // Recuperar las particiones.
        for (int p = 0; p < np; p++) {
            partition_t *partition = &topic->partitions[p];
            int partition_id;
            int leader_rank;

            if (fscanf(file, "%d %d", &partition_id, &leader_rank) != 2 ||
                partition_id != p || leader_rank < 0) {
                goto done;
            }
            partition->leader_rank = leader_rank;

            // Recuperar las replicas.
            for (int r = 0; r < rf; r++) {
                int rank;

                if (fscanf(file, "%d", &rank) != 1 || rank < 0) {
                    goto done;
                }

                // No permitir replicas duplicadas.
                for (int j = 0; j < r; j++) {
                    if (partition->replica_ranks[j] == rank) {
                        goto done;
                    }
                }
                partition->replica_ranks[r] = rank;
            }

            // El lider debe pertenecer al conjunto de replicas.
            if (!metadata_has_replica(partition, leader_rank)) {
                goto done;
            }

            // Recuperar el conjunto ISR.
            for (int r = 0; r < rf; r++) {
                int rank;

                if (fscanf(file, "%d", &rank) != 1 || rank < -1) {
                    goto done;
                }

                if (rank >= 0) {
                    if (!metadata_has_replica(partition, rank)) {
                        goto done;
                    }

                    for (int j = 0; j < r; j++) {
                        if (partition->isr_ranks[j] == rank) {
                            goto done;
                        }
                    }
                }
                partition->isr_ranks[r] = rank;
            }
        }
    }

    // No aceptar contenido adicional inesperado.
    char extra;

    if (fscanf(file, " %c", &extra) != EOF || ferror(file)) {
        goto done;
    }

    recovered.version = version;

    // La recuperacion solo debe realizarse antes de abrir los logs.
    pthread_rwlock_wrlock(&m->lock);

    if (m->num_topics != 0) {
        pthread_rwlock_unlock(&m->lock);
        goto done;
    }

    free(m->topics);

    m->topics = recovered.topics;
    m->num_topics = recovered.num_topics;
    m->topics_capacity = recovered.topics_capacity;
    m->version = recovered.version;

    // Transferir la propiedad de los topicos recuperados.
    recovered.topics = NULL;
    recovered.num_topics = 0;
    recovered.topics_capacity = 0;

    pthread_rwlock_unlock(&m->lock);
    rc = 0;

    done:
        fclose(file);
        cluster_metadata_destroy(&recovered);

    return rc;    
}

int select_partition_leader(const partition_t *partition, const bool *available, int num_brokers) {
    if (!partition || !available || num_brokers <= 0) {
        return -1;
    }

    int selected = -1;

    for (int i = 0; i < partition->num_replicas; i++) {
        int rank = partition->isr_ranks[i];

        // Ignorar posiciones vacias o ranks invalidos.
        if (rank < 0 || rank >= num_brokers) {
            continue;
        }

        // Ignorar el lider anterior.
        if (rank == partition->leader_rank) {
            continue;
        }

        // El candidato debe pertenecer al conjunto de replicas.
        if (!partition_is_replica(partition, rank)) {
            continue;
        }

        // Ignorar brokers no disponibles.
        if (!available[rank]) {
            continue;
        }

        // Seleccion determinista del menor rank.
        if (selected == -1 || rank < selected) {
            selected = rank;
        }
    }

    return selected;
}
