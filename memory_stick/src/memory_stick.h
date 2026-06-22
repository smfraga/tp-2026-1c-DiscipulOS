#include "../../utils/src/utils/hello.h"

t_list *lista_sockets;
void* espacio_memoria_real;
pthread_mutex_t mutex_memoria;
int memory_delay;
int tamanio_memoria;
int conexion_kernel_memory;
t_config *config;
typedef struct {
    int socket;
    char origen[32];
} t_args_conexion;


// ---------------------------- FUNCIONES ----------------------------------
// ---------------------------- INICIALIZACIÓN Y APAGADO ----------------------------
void inicializar_memory_stick(char *archivo_config);
void conectar_kernel_memory();
void apagar_memory_stick();

// ---------------------------- CONEXIONES Y SERVIDOR ----------------------------
void esperar_conexiones(int server_fd);
void *atender_peticiones(void* arg);
void handshake(char *ip, char *puerto);
void handshake_cpu(int conexion);

// ---------------------------- OPERACIONES DE MEMORIA ----------------------------
bool direccion_es_valida(uint32_t desplazamiento, uint32_t tamanio);
void procesar_lectura(int conexion, char *origen);
void procesar_escritura(int conexion, char *origen);