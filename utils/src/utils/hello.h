#ifndef UTILS_HELLO_H_
#define UTILS_HELLO_H_

#include <stdio.h>
#include <stdlib.h>
#include <commons/log.h>
#include <commons/collections/list.h>
#include <commons/string.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <unistd.h>
#include <netdb.h>
#include <string.h>
#include <assert.h>
#include <signal.h>
#include <commons/config.h>
#include <readline/readline.h>
#include <pthread.h>
#include <stdint.h>

extern t_log* logger;

/*-------------------------------- ESTADOS Y ESTRUCTURAS --------------------------------*/
typedef enum
{
    MENSAJE,
    PAQUETE,

    //HANDSHAKES
    HANDSHAKE_CPU,
    HANDSHAKE_MEMORY_STICK,
    HANDSHAKE_IO,
    HANDSHAKE_SWAP,
    HANDSHAKE_KERNEL_SCHEDULER,
    HANDSHAKE_KERNEL_MEMORY

} op_code;

typedef struct
{
    int size;
    void* stream;
} t_buffer;

typedef struct
{
    op_code codigo_operacion;
    t_buffer* buffer;
} t_paquete;

typedef enum {
    KERNEL_MEMORY,
    KERNEL_SCHEDULER,
    CPU,
    IO,
    MEMORY_STICK,
    SWAP
} modulo_code;


/*-------------------------------- SERVIDOR ---------------------------------*/
int iniciar_servidor(char* puerto);
int esperar_cliente(int socket_servidor);
int recibir_operacion(int socket_cliente);
void* recibir_buffer(int* size, int socket_cliente);
char* recibir_mensaje(int socket_cliente);
t_list* recibir_paquete(int socket_cliente);
void iterator(char* value);
void recibirOperaciones(int cliente_fd, modulo_code id);

/*-------------------------------- CLIENTE ----------------------------------*/
void* serializar_paquete(t_paquete* paquete, int bytes);
int crear_conexion(char *ip, char* puerto);
void enviar_mensaje(char* mensaje, int socket_cliente);
void crear_buffer(t_paquete* paquete);
t_paquete* crear_paquete(void);
void agregar_a_paquete(t_paquete* paquete, void* valor, int tamanio);
void enviar_paquete(t_paquete* paquete, int socket_cliente);
void eliminar_paquete(t_paquete* paquete);
void liberar_conexion(int socket_cliente);
void paquete(int conexion, modulo_code id, char *valor);
void terminar_programa(int conexion, t_log *logger, t_config *config);
int conectarConModulo(char* configIp, char* configPuerto, t_config* config);

/*-------------------------------- FUNCIONES EXTRA ----------------------------------*/

t_log *iniciar_logger(char *archivo_log, char *nombre_modulo, t_log_level level);
t_config *iniciar_config(char *nombre_config);
void leer_consola(t_log *logger);
char* obtener_nombre_modulo(modulo_code id);


/**
* @brief Imprime un saludo por consola
* @param quien Módulo desde donde se llama a la función
* @return No devuelve nada
*/
void saludar(char* quien);

#endif 