# Message Broker Distribuido

Proyecto CI-0117 — Programación Paralela y Concurrente.

**Integrantes:**
- Gabriel Arce
- Javier Chacón
- Bryan Jimenez
- Steve Puerto


## 1. Descripción del proyecto

Sistema de mensajería distribuido inspirado en Kafka, desarrollado en C con Pthreads, MPI, sockets TCP y almacenamiento persistente. Cada proceso MPI representa un broker; el rank 0 coordina los metadatos y grupos de consumidores. Los tópicos se dividen en particiones replicadas, con offsets consecutivos, high watermark (HW), retención, rebalanceo y recuperación ante pausas. La elección automática de líderes es una funcionalidad extra.

| Ejecutable | Función |
|---|---|
| `build/brokerd` | Servidor distribuido |
| `build/mbcli` | Administración, producción y consumo |
| `build/mbbench` | Carga concurrente y mediciones CSV |

Todos los comandos de esta guía se ejecutan desde la raíz del repositorio. Los nombres de tópicos de ejemplo deben ser nuevos; si se repite una demostración, usar otros nombres o limpiar los datos deliberadamente. Los resultados indicados son expectativas de reproducción, no nuevas mediciones.

## 2. Requisitos y dependencias

- Linux, GNU Make y compilador C compatible con `-std=c2x`.
- Open MPI (compilador `mpicc`, lanzador `mpirun`, cabeceras de desarrollo), Pthreads y sockets POSIX.
- SSH entre nodos y conectividad TCP para ejecución distribuida; Python 3 opcional para análisis CSV.

En Linux:

```bash
sudo apt update
sudo apt install build-essential openmpi-bin libopenmpi-dev python3 openssh-client
cc --version
mpicc --version
mpirun --version
```

## 3. Compilación

```bash
make
make test
```

| Objetivo | Acción |
|---|---|
| `make` / `make all` | Compila servidor, clientes y pruebas |
| `make test` | Ejecuta las ocho pruebas automatizadas |
| `make run` | Inicia tres brokers locales, puerto base 9000, datos en `data` |
| `make clean` | Elimina `build/` |
| `make clean-data` | Elimina `data/`, incluyendo mensajes, offsets y metadatos |
| `make sinproteccion` | Ejecuta la prueba de carrera sin protección |
| `make sinproteccion-tsan` | Compara la prueba con y sin protección usando ThreadSanitizer |

No ejecutar limpieza con el servidor activo. Guardar los CSV y evidencias antes de borrar datos. `make clean` no elimina los datos persistidos; `make clean-data` no elimina directorios de datos personalizados.

## 4. Ejecución local

Formato:

```text
mpirun -np N ./build/brokerd [puerto_base] [directorio_datos]
```

`N` es el número de procesos MPI; se recomienda 1–3 para pruebas locales. Puerto base predeterminado: 9000. Directorio predeterminado: `data`. El rank `r` escucha en `puerto_base+r` y guarda sus datos en `directorio_datos/broker<r>`. El último puerto no debe superar 65535.

Terminal del servidor:

```bash
make run
# Equivalente:
# mpirun -np 3 ./build/brokerd 9000 data
```

Terminal de clientes:

```bash
./build/mbcli --port 9000 topic-list
./build/mbcli --port 9000 shutdown
```

Esperar a que `mpirun` termine. Para recuperar datos, iniciar nuevamente con la misma cantidad de brokers, puerto base y directorio. No reutilizar el mismo directorio al cambiar la topología para experimentos independientes. Si Open MPI informa falta de slots en una máquina de pruebas, se puede usar `mpirun --oversubscribe -np 3 ./build/brokerd 9000 data`; documentar ese ajuste en las mediciones.

## 5. Ejecución multinodo

Para ejecutar el sistema en un ambiente multinodo se necesitan dos computadoras con Linux conectadas a una misma red local.

Se utilizará la siguiente distribución de brokers:

| Computadora | Dirección IP | Broker | Puerto |
|---|---|---|---|
| A | 192.168.1.10 | 0 | 9000 |
| A | 192.168.1.10 | 1 | 9001 |
| B | 192.168.1.11 | 2 | 9002 |

Las direcciones IP son ejemplos y deben sustituirse por las correspondientes a cada computadora.

### 5.1. Preparación del ambiente

**Ambas computadoras — Terminal 1**

Instalar las dependencias necesarias:

```bash
sudo apt install build-essential openmpi-bin libopenmpi-dev openssh-server python3-matplotlib
sudo service ssh start
```

Obtener la dirección IP de cada computadora:

```bash
hostname -I
```

Desde la raíz del repositorio, compilar el proyecto:

```bash
make
```

Ambas computadoras deben utilizar la misma versión del proyecto, versiones compatibles de Open MPI y la misma ruta absoluta del repositorio.

### 5.2. Configuración de SSH

**Computadora A — Terminal 1**

Generar una clave SSH si no existe previamente:

```bash
ssh-keygen -t ed25519
```

Copiar la clave a la computadora B:

```bash
ssh-copy-id usuario@192.168.1.11
```

Comprobar la conexión:

```bash
ssh usuario@192.168.1.11 hostname
```

Sustituir `usuario` por el nombre de usuario de la computadora B. La conexión debe funcionar sin solicitar contraseña. Si los nombres de usuario son diferentes, configurar el usuario remoto mediante SSH.

Para obtener `usuario`:
```bash
whoami
```

Para obtener `hostname`:
```bash
hostname
```

### 5.3. Configuración de MPI

**Computadora A — Terminal 1**

Crear un archivo llamado `hosts.txt` en la raíz del repositorio con el siguiente contenido:

```text
192.168.1.10 slots=2
192.168.1.11 slots=1
```
```bash
printf "192.168.1.10 slots=2\n192.168.1.11 slots=1\n" > hosts.txt
```

Comprobar que MPI puede ejecutar procesos en ambas computadoras:

```bash
mpirun --hostfile hosts.txt --map-by slot --rank-by slot -np 3 hostname
```

Deben aparecer dos procesos en la computadora A y uno en la computadora B.

### 5.4. Inicio del clúster

**Computadora A — Terminal 1 (servidor)**

```bash
mpirun --hostfile hosts.txt --map-by slot --rank-by slot --display-map -np 3 ./build/brokerd 9000 data_multi
```

Mantener esta terminal abierta durante todas las pruebas.

**Computadora B — Terminal 1**

No es necesario ejecutar ningún comando adicional para iniciar el broker, ya que MPI se encarga de iniciarlo remotamente.

### 5.5. Prueba multinodo

**Computadora A — Terminal 2 (cliente)**

Ejecutar una prueba con dos productores, dos consumidores, tres particiones y factor de replicación de dos:

```bash
./build/mbbench --brokers 192.168.1.10:9000,192.168.1.10:9001,192.168.1.11:9002 --topic prueba_multinodo --group grupo_multinodo --create-topic --partitions 3 --replication 2 --producers 2 --consumers 2 --messages 100 --size 128 --acks all --repeat 1 --env multinodo --csv multinodo.csv
```

Resultados esperados:

- 200 mensajes producidos.
- 200 mensajes consumidos.
- Cero errores de producción y consumo.
- Replicación entre brokers de diferentes computadoras.

**Computadora B — Terminal 1**

Comprobar que el broker remoto ha almacenado información:

```bash
find data_multi -type f
```

### 5.6. Experimentos de rendimiento

**Computadora A — Terminal 2 (cliente)**

Realizar los experimentos de la sección 7.3, sustituyendo las opciones `--port` y `--cluster` por las direcciones de los brokers mediante `--brokers`.

Por ejemplo, para realizar cinco repeticiones del escenario de tres brokers:

```bash
make bench ENV=multinodo CSV=escala_brokers_multi.csv EXPERIMENT=escala_brokers BENCH_ARGS="--brokers 192.168.1.10:9000,192.168.1.10:9001,192.168.1.11:9002 --topic escala_b3_multi --create-topic --partitions 3 --replication 1 --producers 1 --consumers 1 --messages 100 --size 128 --acks 1 --repeat 5"
```

El comando genera el archivo CSV y actualiza las gráficas correspondientes en el directorio `metrics`.

Para el experimento de escalamiento de brokers, iniciar el servidor con las siguientes configuraciones:

| Brokers | Computadora A | Computadora B |
|---|---|---|
| 1 | Broker 0 | — |
| 2 | Broker 0 | Broker 1 |
| 3 | Brokers 0 y 1 | Broker 2 |

**Un broker:**

```bash
mpirun -np 1 ./build/brokerd 9000 data_multi_b1
```

**Dos brokers:**

```bash
mpirun --hostfile hosts.txt --map-by node --display-map -np 2 ./build/brokerd 9000 data_multi_b2
```

**Tres brokers:**

```bash
mpirun --hostfile hosts.txt --map-by slot --rank-by slot --display-map -np 3 ./build/brokerd 9000 data_multi
```

Apagar el clúster antes de cambiar la cantidad de brokers. Comprobar la distribución de los ranks y utilizar las direcciones correspondientes en `--brokers`.

### 5.7. Apagado del clúster

**Computadora A — Terminal 2 (cliente)**

```bash
./build/mbcli --host 192.168.1.10 --port 9000 shutdown
```

Este comando finaliza todos los brokers del clúster.

### 5.8. Consideraciones

- Utilizar una red privada que permita la comunicación TCP y MPI entre ambas computadoras.
- Las direcciones de `--brokers` deben estar ordenadas según los ranks MPI.
- Utilizar `mbbench` para las pruebas multinodo, debido a que `mbcli` presenta limitaciones al redireccionar solicitudes entre computadoras diferentes.
- Mantener los mismos parámetros de carga en los experimentos locales y multinodo.
- Utilizar nombres nuevos para los tópicos al repetir una prueba.
- Conservar los archivos CSV y las gráficas obtenidas.
- En WSL2 puede ser necesaria una configuración adicional de red.


## 6. Uso de mbcli

Formato general:

```text
./build/mbcli [--host HOST] [--port PUERTO] [--base-port PUERTO_BASE] COMANDO [OPCIONES]
```

Los corchetes indican opciones, no caracteres literales. El cliente usa 127.0.0.1, puerto 9092 y base 9000 por defecto; con `make run` indicar siempre `--port 9000` (o 9001/9002). Si se cambia la base del servidor, indicar también `--base-port`.

### 6.1. Parámetros

| Opción | Valores y uso |
|---|---|
| `--host` | DNS o IP; habitual `127.0.0.1` |
| `--port`, `--base-port` | 1–65535; habitual 9000–9002 y base 9000 |
| `--topic` | 1–63 bytes; letras ASCII, números, `.`, `-`, `_`; no `.` ni `..` |
| `--group` | Nombre de grupo, 1–63 bytes; usar nombres simples |
| `--partitions` | Entero positivo; habitual 1–16; para mbbench máximo operativo 256 |
| `--replication` | 1 a min(N,8), incluye al líder |
| `--retention` | Bytes por partición, entero no negativo; 0 = ilimitado (predeterminado) |
| `--key` | Clave opcional, hasta 127 bytes |
| `--value` | Mensaje de 1–4096 bytes; si se omite, lee líneas de stdin |
| `--acks` | `0`, `1`, `all` (también `-1`); predeterminado `1` |
| `--partition` | ID entre 0 y P-1 |
| `--offset` | Entero no negativo; empieza en 0 |
| `--broker-id` | Rank entre 0 y N-1 |
| `--from-beginning` | Bandera sin valor; inicio disponible para grupos sin commit |

Los límites de texto son en bytes, no caracteres Unicode. Usar valores moderados aunque el parser acepte enteros grandes.

### 6.2. Comandos

| Comando | Opciones |
|---|---|
| `topic-create` | `--topic T --partitions P --replication R [--retention B]` |
| `topic-list` | Ninguna |
| `topic-describe` | `--topic T` |
| `produce` | `--topic T [--key K] [--value V] [--acks 0\|1\|all]` |
| `consume` | `--topic T --group G [--from-beginning]` |
| `consume-session` | `--topic T --group G [--partition ID] [--offset O] [--from-beginning]` |
| `group-describe` | `--topic T --group G` |
| `broker-pause` | `--broker-id ID` |
| `broker-resume` | `--broker-id ID` |
| `shutdown` | Ninguna |

También existen `consume-join --topic T --group G [--from-beginning]`, `consume-fetch --topic T --group G [--partition ID] [--offset O]` y `consume-commit --topic T --group G --partition ID --offset O`. Son operaciones de bajo nivel: las membresías se asocian a una conexión y un member_id; invocarlas como procesos independientes no constituye una sesión válida de consumo. Para uso normal utilizar `consume` o `consume-session`, que mantienen la conexión y gestionan el member_id.

### 6.3. Administración y producción

```bash
./build/mbcli --port 9000 topic-create --topic ejemplo --partitions 3 --replication 2
sleep 2
./build/mbcli --port 9000 topic-list
./build/mbcli --port 9000 topic-describe --topic ejemplo
./build/mbcli --port 9000 produce --topic ejemplo --key cliente1 --value "Mensaje individual" --acks all
printf 'Mensaje A\nMensaje B\nMensaje C\n' | ./build/mbcli --port 9000 produce --topic ejemplo --key cliente1 --acks all
```

La misma clave se asigna a la misma partición (hash djb2); sin clave se usa round-robin. El orden se garantiza por partición, no globalmente. La creación de tópicos se propaga de forma asíncrona; esperar y comprobar visibilidad antes de producir.

| ACK | Significado |
|---|---|
| 0 | Sin respuesta del broker; envío exitoso no equivale a almacenamiento confirmado |
| 1 | Confirmación del líder |
| all | Confirmación de réplicas sincronizadas según la política del servidor; puede rechazarse si no hay suficientes ISR |

### 6.4. Consumo y descripción

```bash
./build/mbcli --port 9000 consume --topic ejemplo --group lectores --from-beginning
# Ctrl+C para finalizar el consumidor
./build/mbcli --port 9000 group-describe --topic ejemplo --group lectores
./build/mbcli --port 9000 consume-session --topic ejemplo --group lectura_puntual --partition 0 --from-beginning
./build/mbcli --port 9000 consume-session --topic ejemplo --group lectura_offset --partition 0 --offset 0
```

`consume` permanece activo hasta Ctrl+C y confirma automáticamente cada mensaje. No admite `--partition` ni `--offset`. `consume-session` lee y confirma un mensaje por partición seleccionada/asignada; indicar offset o `--from-beginning` explícitamente. Los grupos nuevos empiezan en el primer offset disponible y los existentes en el último commit más uno, incluso si se indica `--from-beginning` en consumo continuo.

`topic-describe` muestra líder, réplicas, ISR, `log_start`, `log_end` (siguiente offset) y `high_watermark` (límite exclusivo de lectura). `group-describe` muestra generación, miembros, asignaciones, último offset confirmado y lag. Las métricas se consultan secuencialmente y pueden cambiar durante la producción.

## 7. Uso de mbbench

Formato general:

```text
./build/mbbench --topic T [--host H] [--port P] [--cluster N | --brokers H1:P1,H2:P2,...] [opciones]
```

### 7.1. Opciones y valores habituales

| Opción | Predeterminado | Rango / recomendación |
|---|---|---|
| `--topic` | Obligatorio | Nombre nuevo por escenario |
| `--host` | 127.0.0.1 | Host local |
| `--port` | 9092 | 1–65535; usar 9000 con make run |
| `--cluster` | No indicado | 1–16 brokers locales, puertos consecutivos |
| `--brokers` | No indicado | 1–16 pares host:puerto en orden de rank; rank 0 primero |
| `--producers` / `--threads` | 4 | Entero positivo; iniciar con 1–2 |
| `--messages` | 100 | Mensajes por productor; 100–1000 habitual |
| `--size` | 64 | 1–4096 bytes; 128 o 1024 habitual |
| `--acks` | 1 | 0, 1, all o -1 |
| `--consumers` | 0 | Entero no negativo; 0–3 habitual |
| `--group` | mbbench | Nombre del grupo |
| `--keys` | 256 | 1–4096 |
| `--hot-key-ratio` | 0 | 0–1; 0.9 para clave caliente |
| `--repeat` | 1 | Entero positivo; mínimo 5 para informe |
| `--create-topic` | Desactivado | Crea tópico nuevo; requiere partitions y replication |
| `--partitions` | 0 (sin indicar) | 1–256 para benchmark con consumidores |
| `--replication` | 0 (sin indicar) | 1–min(N,8) |
| `--settle` | 500 | ms positivos; espera tras propagación |
| `--timeout` | 5000 | ms positivos; 10000–30000 si necesario |
| `--idle` | 2000 | ms positivos de inactividad tras productores |
| `--env` | local | Etiqueta del ambiente |
| `--scenario` | manual | Etiqueta del experimento |
| `--csv` | No indicado | Ruta de archivo; agrega filas, no sobrescribe |

El parser de enteros positivos acepta hasta 10 000 000 en varias opciones, pero eso no es capacidad operativa. Cada broker tiene cuatro workers TCP; conexiones persistentes pueden ocuparlos, especialmente en rank 0. Evitar saturar el coordinador en los escenarios base y documentar errores o timeouts si aparecen. `--brokers` tiene prioridad sobre `--cluster`. `--partitions` y `--replication` describen el escenario en el CSV; si no se crea el tópico deben coincidir con el tópico existente. No hay opción de retención en mbbench.

### 7.2. Prueba rápida

Con tres brokers locales activos:

```bash
mkdir -p resultados
./build/mbbench --port 9000 --cluster 3 --topic bench_demo --group bench_demo --create-topic --partitions 3 --replication 2 --producers 2 --consumers 2 --messages 100 --size 128 --acks all --timeout 10000 --idle 3000 --env local --scenario demo --csv resultados/demo.csv
./build/mbcli --port 9000 topic-describe --topic bench_demo
./build/mbcli --port 9000 group-describe --topic bench_demo --group bench_demo
```

Esperar 200 mensajes producidos y consumidos si no hay errores. Revisar `err`, `consumer_errors`, offsets y lag. Con ACK 0, `ok` solo contabiliza envíos; verificar consumo para detectar pérdidas.

### 7.3. Experimentos obligatorios

Los siguientes experimentos permiten obtener las métricas de rendimiento solicitadas en el proyecto. Cada configuración se ejecuta cinco veces mediante la opción `--repeat 5`.

Todos los experimentos deben realizarse tanto en un ambiente local como en un ambiente multinodo.

#### Experimento 1: Escalamiento de brokers y particiones

El objetivo es analizar cómo cambia el rendimiento al aumentar la cantidad de brokers y particiones, manteniendo la misma carga de productores y consumidores.

**Escalamiento de brokers**

Iniciar un clúster de un broker:

```bash
mpirun -np 1 ./build/brokerd 9000 data
```

Ejecutar:

```bash
./build/mbbench --port 9000 --cluster 1 --topic escala_b1 --create-topic --partitions 3 --replication 1 --producers 1 --consumers 1 --messages 100 --size 128 --acks 1 --repeat 5 --csv escala_brokers.csv
```

Apagar el clúster:

```bash
./build/mbcli --port 9000 shutdown
```

Iniciar un clúster de dos brokers:

```bash
mpirun -np 2 ./build/brokerd 9000 data_b2
```

Ejecutar:

```bash
./build/mbbench --port 9000 --cluster 2 --topic escala_b2 --create-topic --partitions 3 --replication 1 --producers 1 --consumers 1 --messages 100 --size 128 --acks 1 --repeat 5 --csv escala_brokers.csv
```

Apagar el clúster:

```bash
./build/mbcli --port 9000 shutdown
```

Iniciar un clúster de tres brokers:

```bash
mpirun -np 3 ./build/brokerd 9000 data_b3
```

Ejecutar:

```bash
./build/mbbench --port 9000 --cluster 3 --topic escala_b3 --create-topic --partitions 3 --replication 1 --producers 1 --consumers 1 --messages 100 --size 128 --acks 1 --repeat 5 --csv escala_brokers.csv
```

Mantener los tres brokers activos para los siguientes experimentos.

**Escalamiento de particiones**

Ejecutar las pruebas con 1, 2, 3 y 6 particiones:

```bash
./build/mbbench --port 9000 --cluster 3 --topic escala_p1 --create-topic --partitions 1 --replication 1 --producers 1 --consumers 1 --messages 100 --size 128 --acks 1 --repeat 5 --csv escala_particiones.csv
```

```bash
./build/mbbench --port 9000 --cluster 3 --topic escala_p2 --create-topic --partitions 2 --replication 1 --producers 1 --consumers 1 --messages 100 --size 128 --acks 1 --repeat 5 --csv escala_particiones.csv
```

```bash
./build/mbbench --port 9000 --cluster 3 --topic escala_p3 --create-topic --partitions 3 --replication 1 --producers 1 --consumers 1 --messages 100 --size 128 --acks 1 --repeat 5 --csv escala_particiones.csv
```

```bash
./build/mbbench --port 9000 --cluster 3 --topic escala_p6 --create-topic --partitions 6 --replication 1 --producers 1 --consumers 1 --messages 100 --size 128 --acks 1 --repeat 5 --csv escala_particiones.csv
```

#### Experimento 2: Costo de replicación y niveles de ACK

El objetivo es comparar el rendimiento y la latencia utilizando diferentes factores de replicación y niveles de confirmación.

**Factor de replicación 1:**

```bash
./build/mbbench --port 9000 --cluster 3 --topic replica1_ack0 --create-topic --partitions 3 --replication 1 --producers 1 --consumers 1 --messages 100 --size 128 --acks 0 --repeat 5 --csv replicacion.csv
```

```bash
./build/mbbench --port 9000 --cluster 3 --topic replica1_ack1 --create-topic --partitions 3 --replication 1 --producers 1 --consumers 1 --messages 100 --size 128 --acks 1 --repeat 5 --csv replicacion.csv
```

```bash
./build/mbbench --port 9000 --cluster 3 --topic replica1_ackall --create-topic --partitions 3 --replication 1 --producers 1 --consumers 1 --messages 100 --size 128 --acks all --repeat 5 --csv replicacion.csv
```

**Factor de replicación 2:**

```bash
./build/mbbench --port 9000 --cluster 3 --topic replica2_ack0 --create-topic --partitions 3 --replication 2 --producers 1 --consumers 1 --messages 100 --size 128 --acks 0 --repeat 5 --csv replicacion.csv
```

```bash
./build/mbbench --port 9000 --cluster 3 --topic replica2_ack1 --create-topic --partitions 3 --replication 2 --producers 1 --consumers 1 --messages 100 --size 128 --acks 1 --repeat 5 --csv replicacion.csv
```

```bash
./build/mbbench --port 9000 --cluster 3 --topic replica2_ackall --create-topic --partitions 3 --replication 2 --producers 1 --consumers 1 --messages 100 --size 128 --acks all --repeat 5 --csv replicacion.csv
```

**Factor de replicación 3:**

```bash
./build/mbbench --port 9000 --cluster 3 --topic replica3_ack0 --create-topic --partitions 3 --replication 3 --producers 1 --consumers 1 --messages 100 --size 128 --acks 0 --repeat 5 --csv replicacion.csv
```

```bash
./build/mbbench --port 9000 --cluster 3 --topic replica3_ack1 --create-topic --partitions 3 --replication 3 --producers 1 --consumers 1 --messages 100 --size 128 --acks 1 --repeat 5 --csv replicacion.csv
```

```bash
./build/mbbench --port 9000 --cluster 3 --topic replica3_ackall --create-topic --partitions 3 --replication 3 --producers 1 --consumers 1 --messages 100 --size 128 --acks all --repeat 5 --csv replicacion.csv
```

#### Experimento 3: Escalamiento de consumidores

El objetivo es analizar el rendimiento al aumentar la cantidad de consumidores de un mismo grupo, incluyendo el caso en que existen más consumidores que particiones.

**Un consumidor:**

```bash
./build/mbbench --port 9000 --cluster 3 --topic escala_c1 --create-topic --partitions 2 --replication 2 --producers 1 --consumers 1 --messages 100 --size 128 --acks all --repeat 5 --timeout 15000 --csv escala_consumidores.csv
```

**Dos consumidores:**

```bash
./build/mbbench --port 9000 --cluster 3 --topic escala_c2 --create-topic --partitions 2 --replication 2 --producers 1 --consumers 2 --messages 100 --size 128 --acks all --repeat 5 --timeout 15000 --csv escala_consumidores.csv
```

**Tres consumidores:**

```bash
./build/mbbench --port 9000 --cluster 3 --topic escala_c3 --create-topic --partitions 2 --replication 2 --producers 1 --consumers 3 --messages 100 --size 128 --acks all --repeat 5 --timeout 15000 --csv escala_consumidores.csv
```

En el último caso, uno de los consumidores queda sin una partición asignada. Si se alcanza el límite de conexiones atendidas por los workers, debe registrarse como una limitación del sistema.

#### Experimento 4: Clave caliente

El objetivo es comparar una distribución normal de mensajes con una distribución en la que la mayoría de los mensajes se concentran en una misma partición.

**Distribución normal:**

```bash
./build/mbbench --port 9000 --cluster 3 --topic claves_normal --create-topic --partitions 3 --replication 2 --producers 1 --consumers 1 --messages 100 --size 128 --keys 256 --hot-key-ratio 0 --acks all --repeat 5 --csv clave_caliente.csv
```

**Distribución con clave caliente (90%):**

```bash
./build/mbbench --port 9000 --cluster 3 --topic claves_caliente --create-topic --partitions 3 --replication 2 --producers 1 --consumers 1 --messages 100 --size 128 --keys 256 --hot-key-ratio 0.9 --acks all --repeat 5 --csv clave_caliente.csv
```


#### Finalización

Apagar el clúster local:

```bash
./build/mbcli --port 9000 shutdown
```

Conservar los archivos CSV, las salidas de consola y las características de las computadoras utilizadas. Ejecutar los experimentos individualmente y utilizar nombres nuevos para los tópicos si es necesario repetir alguna prueba.

#### Generación de gráficos
Ejecutar estos comandos para cada archivo csv:
```bash
make metrics CSV=escala_brokers.csv EXPERIMENT=escala_brokers
make metrics CSV=escala_particiones.csv EXPERIMENT=escala_particiones
make metrics CSV=escala_consumidores.csv EXPERIMENT=escala_consumidores
make metrics CSV=replicacion.csv EXPERIMENT=replicacion
make metrics CSV=clave_caliente.csv EXPERIMENT=clave_caliente
```

### 7.4. Interpretación de los resultados

Los archivos CSV generados por `mbbench` contienen la configuración y las métricas obtenidas en cada ejecución.

| Campo | Descripción |
|---|---|
| `brokers` | Cantidad de brokers. |
| `partitions` | Cantidad de particiones. |
| `replication` | Factor de replicación. |
| `threads` | Cantidad de productores. |
| `consumers` | Cantidad de consumidores. |
| `acks` | Nivel de confirmación. |
| `ok` | Operaciones de producción exitosas según el ACK utilizado. |
| `err` | Errores de producción. |
| `consumed` | Mensajes consumidos. |
| `consumer_errors` | Errores de consumo. |
| `total_ms` | Duración de la producción. |
| `throughput_msg_s` | Mensajes producidos por segundo. |
| `consumer_msg_s` | Mensajes consumidos por segundo. |
| `avg_latency_ms` | Latencia promedio. |
| `max_latency_ms` | Latencia máxima. |
| `p50_ms` | Mediana de la latencia. |
| `p99_ms` | Percentil 99 de la latencia. |
| `redirects` | Cantidad de redirecciones. |
| `hot_key_ratio` | Probabilidad de utilizar la clave caliente. |
| `repetition` | Número de repetición. |
| `env` | Ambiente de ejecución. |

Para cada configuración se debe calcular la mediana de las cinco repeticiones.

El rendimiento de producción se utiliza para analizar el escalamiento de brokers y particiones, mientras que el rendimiento de consumo se utiliza para analizar el escalamiento de consumidores.

A partir del rendimiento obtenido se calculan las siguientes métricas:

- Speedup: S(n) = X(n) / X(1).
- Eficiencia: E(n) = S(n) / n.
- Ley de Amdahl: S(n) = 1 / ((1 - f) + f/n).

Donde X(n) representa el rendimiento con n recursos y f representa la fracción paralelizable.

Para los experimentos de replicación y clave caliente se comparan principalmente el rendimiento y la latencia. En las pruebas con `acks=0`, la latencia corresponde al envío del mensaje y no a su confirmación por parte del broker.

## 8. Demostración en vivo

La siguiente demostración presenta las funcionalidades y garantías del sistema mediante una simulación de producción y consumo de pedidos.

### 8.1. Inicio del sistema

**Terminal del servidor:**

```bash
make run
```

Se inicia un clúster de tres brokers:

| Broker | Puerto |
|---|---|
| Broker 0 (coordinador) | 9000 |
| Broker 1 | 9001 |
| Broker 2 | 9002 |

### 8.2. Creación de un tópico replicado

**Terminal de administración:**

```bash
./build/mbcli --port 9000 topic-create --topic pedidos --partitions 3 --replication 2
./build/mbcli --port 9000 topic-list
./build/mbcli --port 9000 topic-describe --topic pedidos
```

Comprobar la creación del tópico, la distribución de las particiones, sus líderes y sus réplicas sincronizadas.

### 8.3. Producción y consumo de mensajes

**Terminal del productor:**

```bash
./build/mbcli --port 9000 produce --topic pedidos --key cliente1 --acks all
```

Introducir los siguientes mensajes:

```text
Pedido 001: recibido
Pedido 001: preparado
Pedido 001: enviado
```

Presionar Ctrl+D para finalizar la producción.

**Terminal del consumidor:**

```bash
./build/mbcli --port 9000 consume --topic pedidos --group inventario --from-beginning
```

**Terminal de administración:**

```bash
./build/mbcli --port 9000 topic-describe --topic pedidos
./build/mbcli --port 9000 group-describe --topic pedidos --group inventario
```

Comprobar:

- Los mensajes con la misma clave pertenecen a la misma partición.
- Los mensajes se reciben en el orden en que fueron producidos.
- Los offsets son consecutivos.
- Los mensajes confirmados son visibles para el consumidor.
- El consumidor confirma sus offsets.
- El lag llega a cero.

Mantener el consumidor activo para la siguiente demostración.

### 8.4. Productores y consumidores concurrentes

**Terminal del consumidor 2:**

```bash
./build/mbcli --port 9000 consume --topic pedidos --group inventario
```

**Terminal de administración:**

```bash
./build/mbcli --port 9000 group-describe --topic pedidos --group inventario
```

Comprobar que las particiones se distribuyen entre ambos consumidores y que cada partición tiene un único consumidor asignado.

**Terminal del productor 1:**

```bash
./build/mbcli --port 9001 produce --topic pedidos --acks all
```

**Terminal del productor 2:**

```bash
./build/mbcli --port 9002 produce --topic pedidos --acks all
```

Introducir mensajes simultáneamente en ambos productores.

Productor 1:

```text
Pedido 002: computadora
Pedido 003: teclado
Pedido 004: monitor
```

Productor 2:

```text
Pedido 005: impresora
Pedido 006: audifonos
Pedido 007: mouse
```

Presionar Ctrl+D en ambos productores.

Comprobar que los consumidores reciben los seis pedidos según las particiones asignadas.

### 8.5. Rebalanceo de consumidores

Detener el consumidor 1 con Ctrl+C.

**Terminal de administración:**

```bash
./build/mbcli --port 9000 group-describe --topic pedidos --group inventario
```

Comprobar que el consumidor 2 recibe una nueva asignación y pasa a atender todas las particiones.

Producir nuevos pedidos:

```bash
./build/mbcli --port 9000 produce --topic pedidos --acks all
```

```text
Pedido 008: telefono
Pedido 009: tableta
Pedido 010: parlantes
```

Presionar Ctrl+D.

Comprobar que el consumidor 2 recibe los tres pedidos.

Detener el consumidor 2 con Ctrl+C y consultar el estado del grupo:

```bash
./build/mbcli --port 9000 group-describe --topic pedidos --group inventario
```

El grupo debe conservar sus offsets confirmados y presentar un lag de cero.

### 8.6. Recuperación de consumidores y grupos independientes

Producir dos pedidos adicionales:

```bash
./build/mbcli --port 9000 produce --topic pedidos --acks all
```

```text
Pedido 011: memoria RAM
Pedido 012: disco SSD
```

Presionar Ctrl+D.

Reincorporar un consumidor al grupo anterior:

```bash
./build/mbcli --port 9000 consume --topic pedidos --group inventario --from-beginning
```

El consumidor debe recibir únicamente los pedidos 011 y 012, debido a que el grupo conserva sus offsets confirmados.

Detener el consumidor con Ctrl+C.

Crear un grupo independiente:

```bash
./build/mbcli --port 9000 consume --topic pedidos --group facturacion --from-beginning
```

El nuevo grupo debe recibir todos los mensajes almacenados en el tópico.

Detener el consumidor con Ctrl+C.

Esto demuestra la persistencia de offsets y la independencia entre grupos de consumidores. El sistema utiliza una semántica de entrega al menos una vez: un mensaje que no haya sido confirmado puede volver a entregarse.

### 8.7. Pausa, reanudación y elección automática de líderes

Consultar el estado inicial del tópico:

```bash
./build/mbcli --port 9000 topic-describe --topic pedidos
```

Pausar el broker 1:

```bash
./build/mbcli --port 9000 broker-pause --broker-id 1
sleep 5
```

Intentar comunicarse directamente con el broker pausado:

```bash
./build/mbcli --port 9001 topic-list
```

El broker no debe responder correctamente.

Consultar nuevamente el tópico:

```bash
./build/mbcli --port 9000 topic-describe --topic pedidos
```

Comprobar que el broker 2 asume el liderazgo de la partición 1 y que el broker pausado deja de pertenecer al ISR.

Producir mensajes con ACK 1 utilizando una clave que corresponde a la partición 1:

```bash
./build/mbcli --port 9002 produce --topic pedidos --key mensaje1 --acks 1
```

```text
Pedido 013: recibido
Pedido 013: preparado
Pedido 013: enviado
```

Presionar Ctrl+D.

Intentar producir un mensaje con ACK all:

```bash
./build/mbcli --port 9002 produce --topic pedidos --key mensaje1 --value "Pedido 014: recibido" --acks all
```

La solicitud debe rechazarse debido a la falta de réplicas sincronizadas.

Reanudar el broker 1:

```bash
./build/mbcli --port 9000 broker-resume --broker-id 1
sleep 5
./build/mbcli --port 9000 topic-describe --topic pedidos
```

Esperar hasta que el broker recuperado vuelva a pertenecer al ISR.

Producir nuevamente con ACK all:

```bash
./build/mbcli --port 9002 produce --topic pedidos --key mensaje1 --value "Pedido 014: recibido" --acks all
```

Consumir los pedidos pendientes:

```bash
./build/mbcli --port 9000 consume --topic pedidos --group inventario
```

Comprobar que se reciben los tres estados del pedido 013 y el pedido 014.

Detener el consumidor con Ctrl+C.

Esta demostración permite comprobar la detección de fallos, la elección automática de líderes, la recuperación de réplicas y la conservación de mensajes.

### 8.8. Persistencia y recuperación del sistema

Consultar el estado del tópico y del grupo antes del apagado:

```bash
./build/mbcli --port 9000 topic-describe --topic pedidos
./build/mbcli --port 9000 group-describe --topic pedidos --group inventario
```

Apagar el clúster:

```bash
./build/mbcli --port 9000 shutdown
```

**Terminal del servidor:**

```bash
make run
```

No eliminar los datos almacenados.

**Terminal de administración:**

```bash
./build/mbcli --port 9000 topic-list
./build/mbcli --port 9000 topic-describe --topic pedidos
./build/mbcli --port 9000 group-describe --topic pedidos --group inventario
```

Comprobar que los tópicos, mensajes y offsets confirmados se conservan después del reinicio.

Una vez recuperadas las réplicas, producir un nuevo pedido:

```bash
./build/mbcli --port 9000 produce --topic pedidos --value "Pedido 015: recibido" --acks all
```

Reincorporar un consumidor:

```bash
./build/mbcli --port 9000 consume --topic pedidos --group inventario
```

El consumidor debe recibir únicamente el pedido 015.

Detener el consumidor con Ctrl+C.

Consultar todos los mensajes almacenados mediante un nuevo grupo:

```bash
./build/mbcli --port 9000 consume --topic pedidos --group auditoria --from-beginning
```

Comprobar que los mensajes producidos antes y después del reinicio se encuentran disponibles.

Detener el consumidor con Ctrl+C.

### 8.9. Retención de mensajes

Crear un tópico con un límite de almacenamiento de 8192 bytes por partición:

```bash
./build/mbcli --port 9000 topic-create --topic notificaciones --partitions 1 --replication 1 --retention 8192
sleep 2
```

Generar 40 mensajes de 1024 bytes para superar el límite de almacenamiento:

```bash
./build/mbbench --port 9000 --cluster 3 --topic notificaciones --partitions 1 --replication 1 --producers 1 --messages 40 --size 1024 --acks 1
```

Consultar el estado del tópico:

```bash
./build/mbcli --port 9000 topic-describe --topic notificaciones
```

Comprobar que `log_start` es mayor que cero y que `log_end` es igual a 40.

Solicitar un mensaje cuyo offset ya fue eliminado:

```bash
./build/mbcli --port 9000 consume-session --topic notificaciones --group historial --partition 0 --offset 0
```

El sistema debe informar que el offset solicitado ya no está disponible y continuar desde el primer offset disponible según la política de retención.

Producir un nuevo mensaje:

```bash
./build/mbcli --port 9000 produce --topic notificaciones --value "Nueva notificacion del sistema" --acks 1
```

Consultar nuevamente el tópico:

```bash
./build/mbcli --port 9000 topic-describe --topic notificaciones
```

Comprobar que el nuevo mensaje recibe el offset 40 y que los offsets eliminados no se reutilizan.

### 8.10. Condición de carrera

Apagar el clúster:

```bash
./build/mbcli --port 9000 shutdown
```

Ejecutar las pruebas con los mecanismos de sincronización activos:

```bash
make test
```

Ejecutar la demostración sin mecanismos de protección:

```bash
make sinproteccion
```

Opcionalmente, utilizar ThreadSanitizer:

```bash
make sinproteccion-tsan
```

Comparar los resultados obtenidos con y sin protección para demostrar la importancia de los mecanismos de sincronización. La aparición de errores sin protección es no determinista.

### 8.11. Garantías demostradas

| Garantía | Demostración |
|---|---|
| Orden por partición | Producción y consumo de pedidos. |
| Particionado determinista | Producción con la misma clave. |
| Durabilidad | Confirmaciones, pausa y recuperación. |
| Consistencia de réplicas | Estado del ISR, high watermark y recuperación. |
| Visibilidad | Producción y consumo concurrente. |
| Asignación exclusiva | Distribución de particiones y rebalanceo. |
| Entrega al menos una vez | Recuperación de consumidores y offsets confirmados. |
| Persistencia | Apagado y reinicio del clúster. |
| Retención | Eliminación de mensajes antiguos sin reutilizar offsets. |
| Sincronización | Demostración de la condición de carrera. |
| Elección automática de líderes (extra) | Pausa del broker líder y elección de una réplica. |

## 9. Políticas de retención y consumo

- `--retention 0` desactiva la retención; un valor positivo limita bytes por partición. Se eliminan segmentos antiguos completos, sin tocar el segmento activo y solo cuando su final no supera el HW. El límite puede superarse temporalmente por granularidad de segmentos o registros aún no confirmados.
- Los offsets no se reutilizan. Una solicitud de un offset eliminado avanza al primer disponible y devuelve el offset realmente leído. El consumidor confirma ese offset.
- Los commits son por grupo y partición. El consumo continuo conserva commits previos aun con `--from-beginning`; no existe un comando de reset de offsets.
- ACK 0 no garantiza almacenamiento; ACK 1 no garantiza replicación completa. ACK all y HW se interpretan según ISR y las comprobaciones del servidor.
- El coordinador es fijo (rank 0). La pausa simula indisponibilidad temporal; no equivale a tolerancia a la terminación física de un proceso MPI. La recuperación de una réplica cuyo offset quedó por debajo del inicio retenido del líder no está garantizada por el mecanismo actual de sincronización. No afirmar que la prueba de pausa sin retención cubre ese caso.
- El extra implementado es elección automática de líderes. No se implementa productor idempotente ni compactación por clave.
