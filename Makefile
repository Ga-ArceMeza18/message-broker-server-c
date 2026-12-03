CFLAGS = -std=c2x -Wall -Wextra -pedantic -O2 -g -pthread -Iinclude -D_POSIX_C_SOURCE=200809L

CLIENT_SRC = src/mbcli.c src/mbbench.c
BROKER_SRC = $(filter-out $(CLIENT_SRC),$(wildcard src/*.c))

# Módulos de almacenamiento que usan los tópicos
STORAGE_SRC = src/topic.c src/partition_log.c src/message.c

TESTS = build/test_cluster_metadata build/test_message build/test_partition_log build/test_topic build/test_failure_detector build/test_consumer_group build/test_determinism build/test_log_race

all: build/brokerd build/mbcli build/mbbench $(TESTS)

build/brokerd: $(BROKER_SRC) include/*.h
	@mkdir -p build
	mpicc $(CFLAGS) $(BROKER_SRC) -o $@

build/mbcli: src/mbcli.c src/protocol.c include/protocol.h
	@mkdir -p build
	$(CC) $(CFLAGS) src/mbcli.c src/protocol.c -o $@

build/mbbench: src/mbbench.c src/protocol.c include/protocol.h
	@mkdir -p build
	$(CC) $(CFLAGS) src/mbbench.c src/protocol.c -o $@

build/test_topic: tests/test_topic.c src/cluster_metadata.c $(STORAGE_SRC) include/*.h
	@mkdir -p build
	$(CC) $(CFLAGS) tests/test_topic.c src/cluster_metadata.c $(STORAGE_SRC) -o $@

build/test_message: tests/test_message.c src/message.c include/message.h
	@mkdir -p build
	$(CC) $(CFLAGS) tests/test_message.c src/message.c -o $@

build/test_partition_log: tests/test_partition_log.c src/partition_log.c src/message.c include/partition_log.h include/message.h
	@mkdir -p build
	$(CC) $(CFLAGS) tests/test_partition_log.c src/partition_log.c src/message.c -o $@

build/test_failure_detector: tests/test_failure_detector.c src/failure_detector.c include/failure_detector.h
	@mkdir -p build
	$(CC) $(CFLAGS) tests/test_failure_detector.c src/failure_detector.c -o $@

build/test_consumer_group: tests/test_consumer_group.c src/consumer_group_t.c include/consumer_group_t.h include/group_member_t.h
	@mkdir -p build
	$(CC) $(CFLAGS) tests/test_consumer_group.c src/consumer_group_t.c -o $@

build/test_cluster_metadata: tests/test_cluster_metadata.c src/cluster_metadata.c $(STORAGE_SRC) include/*.h
	@mkdir -p build
	$(CC) $(CFLAGS) tests/test_cluster_metadata.c src/cluster_metadata.c $(STORAGE_SRC) -o $@

build/test_determinism: tests/test_determinism.c src/protocol.c src/cluster_metadata.c src/consumer_group_t.c $(STORAGE_SRC) include/*.h
	@mkdir -p build
	$(CC) $(CFLAGS) tests/test_determinism.c src/protocol.c src/cluster_metadata.c src/consumer_group_t.c $(STORAGE_SRC) -o $@

test: $(TESTS)
	./build/test_cluster_metadata
	./build/test_message
	./build/test_partition_log
	./build/test_topic
	./build/test_failure_detector
	./build/test_consumer_group
	./build/test_determinism
	./build/test_log_race

RACE_SRC = tests/test_log_race.c src/partition_log.c src/message.c
RACE_DEPS = $(RACE_SRC) include/partition_log.h include/message.h

# Prueba de escrituras concurrentes en el log, compilada normal
build/test_log_race: $(RACE_DEPS)
	@mkdir -p build
	$(CC) $(CFLAGS) $(RACE_SRC) -o $@

# La misma prueba sin el lock de log_append
build/test_log_race_sp: $(RACE_DEPS)
	@mkdir -p build
	$(CC) $(CFLAGS) -DSIN_PROTECCION $(RACE_SRC) -o $@

# Con ThreadSanitizer, con y sin el lock
build/test_log_race_tsan: $(RACE_DEPS)
	@mkdir -p build
	$(CC) $(CFLAGS) -O1 -fsanitize=thread $(RACE_SRC) -o $@

build/test_log_race_sp_tsan: $(RACE_DEPS)
	@mkdir -p build
	$(CC) $(CFLAGS) -O1 -fsanitize=thread -DSIN_PROTECCION $(RACE_SRC) -o $@

RACE_RUNS ?= 10

# Corre la prueba sin protección una vez mostrando los conteos y luego
# RACE_RUNS veces para ver en cuántas corridas aparece la carrera
sinproteccion: build/test_log_race_sp
	-./build/test_log_race_sp
	@fails=0; for i in $$(seq $(RACE_RUNS)); do \
		./build/test_log_race_sp > /dev/null || fails=$$((fails + 1)); \
	done; \
	echo "SIN_PROTECCION: la carrera apareció en $$fails de $(RACE_RUNS) corridas"

# ThreadSanitizer con el lock no debe reportar nada, sin el lock reporta la carrera
sinproteccion-tsan: build/test_log_race_tsan build/test_log_race_sp_tsan
	@echo "=== Con lock ==="
	-./build/test_log_race_tsan
	@echo "=== SIN_PROTECCION ==="
	-TSAN_OPTIONS="halt_on_error=0" ./build/test_log_race_sp_tsan 2>&1 | grep -m1 -A12 "WARNING: ThreadSanitizer"

run: build/brokerd
	mpirun -np 3 ./build/brokerd 9000 data

clean:
	rm -rf build

clean-data:
	rm -rf data


PYTHON ?= python3
BENCH_ARGS ?=
CSV ?= escala_brokers.csv
EXPERIMENT ?= escala_brokers
ENV ?= local

bench: build/mbbench
	./build/mbbench $(BENCH_ARGS) --env $(ENV) --csv $(CSV)
	$(PYTHON) metrics/metrics.py $(CSV) --experiment $(EXPERIMENT)

metrics:
	$(PYTHON) metrics/metrics.py $(CSV) --experiment $(EXPERIMENT)


.PHONY: all test run clean clean-data sinproteccion sinproteccion-tsan bench metrics
