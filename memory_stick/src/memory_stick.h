#include "../../utils/src/utils/hello.h"

t_list *lista_sockets;
void* espacio_memoria_real;
pthread_mutex_t mutex_memoria;
int memory_delay;
int tamanio_memoria;

bool direccion_es_valida(uint32_t desplazamiento, uint32_t tamanio);
void procesar_lectura(int conexion);
void procesar_escritura(int conexion);
void *atender_cpu_y_km(void* arg);
void esperar_conexiones(int server_fd);
void handshake(int tamanio, int conexion, char *ip, char *puerto);