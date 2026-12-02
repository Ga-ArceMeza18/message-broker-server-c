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

Ejemplo con dos máquinas Linux, `nodoA` y `nodoB` (sustituir por nombres DNS/IP reales). Se necesitan Open MPI compatible, ejecutables compilados en ambos nodos, rutas equivalentes, acceso SSH sin interacción y puertos TCP accesibles entre máquinas. MPI también requiere conectividad para sus propios canales. Usar una red privada autorizada; el servicio TCP no debe exponerse a Internet.

### 5.1. Prueba multinodo en vivo

Esta prueba permite demostrar el funcionamiento del sistema distribuido utilizando dos computadoras físicas conectadas a una misma red local, con tres brokers distribuidos entre ambas.

#### Distribución de los brokers

| Computadora | Dirección IP de ejemplo | Rank MPI | Puerto |
|---|---|---|---|
| A | 192.168.1.10 | 0 (coordinador) | 9000 |
| A | 192.168.1.10 | 1 | 9001 |
| B | 192.168.1.11 | 2 | 9002 |

Las direcciones IP deben sustituirse por las correspondientes a las computadoras utilizadas.

#### Preparación del ambiente

En ambas computadoras, instalar las dependencias necesarias:

```bash
sudo apt update
sudo apt install build-essential openmpi-bin libopenmpi-dev openssh-server
sudo service ssh start
```

Verificar las versiones de las herramientas:

```bash
gcc --version
mpirun --version
```

Actualizar y compilar el repositorio en ambas computadoras.

Se recomienda utilizar la misma versión de Open MPI, la misma versión del código fuente y la misma ruta absoluta del repositorio en ambas computadoras.

#### Configuración de la red

Obtener las direcciones IP de ambas computadoras:

```bash
hostname -I
```

Verificar la conectividad desde la computadora A:

```bash
ping -c 4 192.168.1.11
```

Verificar la conectividad desde la computadora B:

```bash
ping -c 4 192.168.1.10
```

Desde la computadora A, generar una clave SSH si no existe una previamente:

```bash
ssh-keygen -t ed25519
```

Copiar la clave pública a la computadora B:

```bash
ssh-copy-id usuario@192.168.1.11
```

Comprobar que la conexión funciona sin solicitar contraseña:

```bash
ssh usuario@192.168.1.11 hostname
```

Sustituir `usuario` por el nombre de usuario de la computadora B. Si los usuarios de ambas computadoras son diferentes, configurar SSH para que MPI utilice el usuario remoto correspondiente.

#### Configuración de los nodos MPI

Crear el archivo `hosts.txt` en la raíz del repositorio de la computadora A:

```text
192.168.1.10 slots=2
192.168.1.11 slots=1
```

Verificar la distribución de los procesos MPI:

```bash
mpirun --hostfile hosts.txt --map-by slot --rank-by slot -np 3 hostname
```

La salida debe mostrar dos procesos ejecutándose en la computadora A y uno en la computadora B. El orden de impresión puede variar.

#### Inicio del clúster

Desde la computadora A, ejecutar:

```bash
mpirun --hostfile hosts.txt --map-by slot --rank-by slot --display-map -np 3 ./build/brokerd 9000 data_multi
```

El argumento `--display-map` permite visualizar la distribución de los procesos MPI entre las computadoras.

Desde la computadora B, comprobar que el broker remoto se encuentra en ejecución:

```bash
ps -ef | grep '[b]rokerd'
```

Verificar que el broker escucha en el puerto correspondiente:

```bash
ss -ltnp | grep 9002
```

No es necesario iniciar manualmente el servidor en la computadora B, ya que MPI se encarga de ejecutar los procesos remotos.

#### Prueba de producción, consumo y replicación

Desde una segunda terminal de la computadora A, ejecutar:

```bash
./build/mbbench --brokers 192.168.1.10:9000,192.168.1.10:9001,192.168.1.11:9002 --topic prueba_multinodo --group grupo_multinodo --create-topic --partitions 3 --replication 2 --producers 2 --consumers 2 --messages 100 --size 128 --acks all --repeat 1 --env multinodo --scenario prueba_multinodo --csv multinodo.csv
```

Configuración de la prueba:

| Parámetro | Valor |
|---|---|
| Computadoras físicas | 2 |
| Brokers | 3 |
| Particiones | 3 |
| Factor de replicación | 2 |
| Productores | 2 |
| Consumidores | 2 |
| Mensajes por productor | 100 |
| Tamaño del payload | 128 bytes |
| Nivel de confirmación | ACK all |
| Repeticiones | 1 |
| Mensajes totales | 200 |

Resultados esperados:

- 200 mensajes producidos correctamente.
- 200 mensajes consumidos correctamente.
- Cero errores de producción.
- Cero errores de consumo.
- Replicación de mensajes entre brokers ubicados en computadoras diferentes.
- Generación del archivo `multinodo.csv` con las métricas obtenidas.

Utilizar nombres de tópicos y grupos nuevos si se desea repetir la prueba sin interferencia de datos anteriores.

#### Verificación del almacenamiento remoto

Desde la computadora B, consultar los archivos persistidos por el broker remoto:

```bash
find data_multi -type f
```

Consultar el espacio utilizado por el almacenamiento:

```bash
du -ah data_multi
```

Esto permite comprobar que el broker remoto participa en el almacenamiento distribuido de los mensajes.

#### Medición de rendimiento multinodo

Para obtener resultados experimentales con cinco repeticiones, ejecutar:

```bash
./build/mbbench --brokers 192.168.1.10:9000,192.168.1.10:9001,192.168.1.11:9002 --topic bench_multinodo --group grupo_bench_multinodo --create-topic --partitions 3 --replication 2 --producers 2 --consumers 2 --messages 100 --size 128 --acks all --repeat 5 --env multinodo --scenario bench_multinodo --csv rendimiento_multinodo.csv
```

Consultar los resultados:

```bash
cat rendimiento_multinodo.csv
```

Los resultados deben utilizarse para calcular las medianas de las métricas de rendimiento y compararlas con las obtenidas en el ambiente local bajo la misma configuración de carga.

#### Apagado del clúster

Desde la computadora A:

```bash
./build/mbcli --host 192.168.1.10 --port 9000 shutdown
```

Comprobar desde la computadora B que el proceso remoto ha finalizado:

```bash
ps -ef | grep '[b]rokerd'
```

#### Limpieza de los datos

Una vez finalizadas las pruebas y respaldados los resultados, ejecutar en ambas computadoras:

```bash
rm -rf data_multi
```

Este comando elimina permanentemente los mensajes, metadatos y offsets almacenados durante las pruebas multinodo. No debe ejecutarse mientras el clúster se encuentre activo.

#### Consideraciones y limitaciones

- Ambas computadoras deben tener conectividad de red y versiones compatibles de Open MPI.
- Los firewalls deben permitir las conexiones TCP del servidor y las comunicaciones requeridas por MPI.
- En ambientes WSL2, puede ser necesaria una configuración adicional de red.
- Las direcciones proporcionadas mediante `--brokers` deben estar ordenadas según los ranks MPI.
- Para las pruebas multinodo se recomienda utilizar `mbbench`, ya que permite especificar la dirección IP y el puerto de cada broker.
- El cliente `mbcli` presenta limitaciones al redireccionar solicitudes entre brokers ubicados en diferentes computadoras. Se recomienda utilizarlo principalmente para operaciones administrativas dirigidas al coordinador.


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

En esta sección se presentan los comandos necesarios para realizar los cuatro experimentos de rendimiento solicitados. Cada experimento debe realizarse tanto en un ambiente local como en un ambiente multinodo.

Todos los experimentos utilizan la siguiente configuración base:

| Parámetro | Valor |
|---|---|
| Repeticiones por configuración | 5 |
| Mensajes por productor | 100 |
| Tamaño del mensaje | 128 bytes |
| Cantidad de claves | 256 |

#### Preparación

Antes de comenzar, ejecutar en la terminal de clientes:

```bash
mkdir -p resultados
ENV=local
RUN=$(date +%Y%m%d_%H%M%S)
BROKERS=127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002
```

Los resultados se almacenarán en el directorio `resultados`. La variable `RUN` permite generar nombres únicos para los tópicos y grupos de cada ejecución.

La opción `--repeat 5 --create-topic` crea un tópico y un grupo independientes para cada repetición.

#### Experimento 1: Escalamiento de brokers y particiones

**Objetivo:** determinar cómo cambia el rendimiento al aumentar la cantidad de brokers y particiones.

##### A. Escalamiento de brokers

| Brokers | Particiones | Replicación | Productores | Consumidores | ACK |
|---|---|---|---|---|---|
| 1 | 1 | 1 | 1 | 1 | 1 |
| 2 | 2 | 1 | 1 | 1 | 1 |
| 3 | 3 | 1 | 1 | 1 | 1 |

En la terminal del servidor:

```bash
N=1
mpirun -np "$N" ./build/brokerd 9000 "data_escala_${N}"
```

En la terminal de clientes:

```bash
N=1
./build/mbbench --port 9000 --cluster "$N" --topic "e1_${RUN}_b${N}" --group "g1_${RUN}_b${N}" --create-topic --partitions "$N" --replication 1 --producers 1 --consumers 1 --messages 100 --size 128 --acks 1 --repeat 5 --timeout 10000 --idle 3000 --env "$ENV" --scenario escala_brokers --csv "resultados/${ENV}_${RUN}_escala_brokers.csv"
```

Apagar el servidor:

```bash
./build/mbcli --port 9000 shutdown
```

Repetir el procedimiento cambiando `N=1` por `N=2` y posteriormente por `N=3` en ambas terminales.

##### B. Escalamiento de particiones

| Brokers | Particiones | Replicación | Productores | Consumidores | ACK |
|---|---|---|---|---|---|
| 3 | 1 | 1 | 1 | 1 | 1 |
| 3 | 2 | 1 | 1 | 1 | 1 |
| 3 | 3 | 1 | 1 | 1 | 1 |
| 3 | 6 | 1 | 1 | 1 | 1 |

Iniciar un clúster de tres brokers:

```bash
make run
```

En la terminal de clientes:

```bash
for P in 1 2 3 6; do
    ./build/mbbench --brokers "$BROKERS" --topic "e1p_${RUN}_${P}" --group "g1p_${RUN}_${P}" --create-topic --partitions "$P" --replication 1 --producers 1 --consumers 1 --messages 100 --size 128 --acks 1 --repeat 5 --timeout 10000 --idle 3000 --env "$ENV" --scenario escala_particiones --csv "resultados/${ENV}_${RUN}_escala_particiones.csv" || break
done
```

Mantener los tres brokers activos para los siguientes experimentos.

#### Experimento 2: Costo de replicación y niveles de ACK

**Objetivo:** determinar el impacto de la replicación y los niveles de confirmación sobre el rendimiento y la latencia.

| Parámetro | Valores |
|---|---|
| Brokers | 3 |
| Particiones | 3 |
| Factor de replicación | 1, 2, 3 |
| Productores | 1 |
| Consumidores | 1 |
| ACK | 0, 1, all |

Ejecutar en la terminal de clientes:

```bash
for R in 1 2 3; do
    for A in 0 1 all; do
        ./build/mbbench --brokers "$BROKERS" --topic "e2_${RUN}_${R}_${A}" --group "g2_${RUN}_${R}_${A}" --create-topic --partitions 3 --replication "$R" --producers 1 --consumers 1 --messages 100 --size 128 --acks "$A" --repeat 5 --timeout 10000 --idle 3000 --env "$ENV" --scenario replicacion --csv "resultados/${ENV}_${RUN}_replicacion.csv" || break 2
    done
done
```

Se ejecutarán las nueve combinaciones posibles de replicación y ACK, con cinco repeticiones cada una.

#### Experimento 3: Escalamiento de consumidores

**Objetivo:** determinar cómo cambia el rendimiento al aumentar la cantidad de consumidores de un grupo.

| Brokers | Particiones | Replicación | Productores | Consumidores | ACK |
|---|---|---|---|---|---|
| 3 | 2 | 2 | 1 | 1 | all |
| 3 | 2 | 2 | 1 | 2 | all |
| 3 | 2 | 2 | 1 | 3 | all |

Ejecutar en la terminal de clientes:

```bash
for C in 1 2 3; do
    ./build/mbbench --brokers "$BROKERS" --topic "e3_${RUN}_${C}" --group "g3_${RUN}_${C}" --create-topic --partitions 2 --replication 2 --producers 1 --consumers "$C" --messages 100 --size 128 --acks all --repeat 5 --timeout 15000 --idle 3000 --env "$ENV" --scenario escala_consumidores --csv "resultados/${ENV}_${RUN}_escala_consumidores.csv" || break
done
```

El último escenario permite observar qué sucede cuando existen más consumidores que particiones. En este caso, uno de los consumidores quedará sin una partición asignada.

Este escenario también puede alcanzar el límite de conexiones atendidas por los workers del coordinador. Si ocurre, debe registrarse como parte de los resultados.

#### Experimento 4: Clave caliente

**Objetivo:** analizar el impacto de concentrar la mayoría de los mensajes en una misma partición.

| Parámetro | Distribución normal | Clave caliente |
|---|---|---|
| Brokers | 3 | 3 |
| Particiones | 3 | 3 |
| Replicación | 2 | 2 |
| Productores | 1 | 1 |
| Consumidores | 1 | 1 |
| ACK | all | all |
| Probabilidad de clave caliente | 0% | 90% |

Ejecutar en la terminal de clientes:

```bash
for H in 0 0.9; do
    ./build/mbbench --brokers "$BROKERS" --topic "e4_${RUN}_${H}" --group "g4_${RUN}_${H}" --create-topic --partitions 3 --replication 2 --producers 1 --consumers 1 --messages 100 --size 128 --keys 256 --hot-key-ratio "$H" --acks all --repeat 5 --timeout 10000 --idle 3000 --env "$ENV" --scenario clave_caliente --csv "resultados/${ENV}_${RUN}_clave_caliente.csv" || break
done
```

La proporción real de mensajes asociados a la clave caliente puede variar debido a la generación aleatoria de claves.

#### Repetir los experimentos en multinodo

Configurar e iniciar el ambiente multinodo siguiendo las instrucciones de la sección 5.

En la terminal de clientes, cambiar las siguientes variables:

```bash
ENV=multinodo
RUN=$(date +%Y%m%d_%H%M%S)
BROKERS=192.168.1.10:9000,192.168.1.10:9001,192.168.1.11:9002
```

Sustituir las direcciones IP por las correspondientes a las computadoras utilizadas.

Los experimentos 1B, 2, 3 y 4 pueden ejecutarse utilizando los mismos comandos anteriores.

Para el experimento 1A, iniciar el clúster con las siguientes distribuciones:

| Brokers | Computadora A | Computadora B |
|---|---|---|
| 1 | Broker 0 | Ninguno |
| 2 | Broker 0 | Broker 1 |
| 3 | Brokers 0 y 1 | Broker 2 |

El escenario de un broker funciona como referencia para calcular el speedup.

En cada caso, sustituir `--port 9000 --cluster "$N"` por `--brokers "$BROKERS"` y configurar la variable `BROKERS` según la distribución real de los ranks MPI.

Mantener los demás parámetros iguales para que los resultados sean comparables entre ambos ambientes.

#### Finalización y resultados

Una vez finalizados los experimentos, apagar el clúster.

En ambiente local:

```bash
./build/mbcli --port 9000 shutdown
```

En ambiente multinodo:

```bash
./build/mbcli --host 192.168.1.10 --port 9000 shutdown
```

Consultar los archivos generados:

```bash
ls -lh resultados/
```

Cada ambiente generará cinco archivos CSV:

| Archivo | Contenido |
|---|---|
| `*_escala_brokers.csv` | Escalamiento de brokers. |
| `*_escala_particiones.csv` | Escalamiento de particiones. |
| `*_replicacion.csv` | Replicación y niveles de ACK. |
| `*_escala_consumidores.csv` | Escalamiento de consumidores. |
| `*_clave_caliente.csv` | Distribución normal y clave caliente. |

#### Resumen de las mediciones

| Experimento | Configuraciones | Repeticiones | Mediciones |
|---|---|---|---|
| Escalamiento de brokers | 3 | 5 | 15 |
| Escalamiento de particiones | 4 | 5 | 20 |
| Replicación y ACK | 9 | 5 | 45 |
| Escalamiento de consumidores | 3 | 5 | 15 |
| Clave caliente | 2 | 5 | 10 |
| **Total por ambiente** | **21** | | **105** |
| **Total en ambos ambientes** | **42** | | **210** |

#### Recomendaciones

- No ejecutar varios experimentos simultáneamente.
- Mantener la misma configuración de carga en ambos ambientes.
- Guardar los CSV y las salidas de consola.
- Registrar las características de las computadoras utilizadas.
- Si una ejecución falla, conservar su evidencia y repetirla con nombres de tópicos y grupos nuevos.
- Utilizar la mediana de las cinco repeticiones para el análisis de rendimiento.

### 7.4. Interpretación del CSV

| Campos | Interpretación |
|---|---|
| `topic,threads,messages_per_thread,payload_size,acks` | Configuración de productores; all se registra como -1 |
| `total_msgs,ok,err,total_ms` | Intentos, éxitos según ACK, errores y duración de producción |
| `throughput_msg_s,mb_s` | Rendimiento de producción y tasa de bytes |
| `avg_latency_ms,max_latency_ms,p50_ms,p99_ms` | Latencias de producción; ACK 0 mide envío, no confirmación |
| `consumers,consumed,consumer_msg_s,consumer_errors` | Carga, rendimiento y errores de consumo |
| `brokers,partitions,replication,hot_key_ratio` | Configuración del escenario |
| `repetition,env,redirects,scenario` | Repetición, ambiente, redirecciones y etiqueta |

Calcular la mediana de cada métrica sobre las cinco corridas válidas, no el promedio de percentiles. Usar throughput de producción para escalamiento de brokers/particiones y `consumer_msg_s` para escalamiento de consumidores. Speedup S(n)=X(n)/X(1), eficiencia E(n)=S(n)/n y Amdahl S(n)=1/((1-f)+f/n). Estimar f a partir de los datos y discutir las limitaciones del modelo; no forzar una interpretación si el ajuste no es físicamente razonable. Comparar ACK y clave caliente mediante rendimiento y latencia; distinguir los parámetros que no representan recursos paralelos.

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
