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
#include <fcntl.h>
#include <limits.h>
#include <commons/collections/queue.h>
#include <semaphore.h>

extern t_log *logger;

/*-------------------------------- ESTADOS Y ESTRUCTURAS --------------------------------*/
typedef enum
{
    // BASICOS
    MENSAJE,
    PAQUETE,

    // HANDSHAKES
    HANDSHAKE_CPU,
    HANDSHAKE_MEMORY_STICK,
    HANDSHAKE_IO,
    HANDSHAKE_SWAP,
    HANDSHAKE_KERNEL_SCHEDULER,
    HANDSHAKE_KERNEL_MEMORY,

    // KERNEL SCHEDULER Y CPU
    EJECUTAR_PROCESO,
    CPU_DISPONIBLE,
    INTERRUPCION,
    FIN_QUANTUM,
    SYSCALL,
    SEG_FAULT,
    DESALOJO_COMPACTACION,

    // MEMORY STICK - CPU - KERNEL MEMORY - KERNEL SCHEDULER
    SOLICITUD_LECTURA_MEMORIA,
    CONFIRMACION_LECTURA,
    SOLICITUD_ESCRITURA_MEMORIA,
    CONFIRMACION_ESCRITURA,
    RESPUESTA_LECTURA_MEMORIA,

    // KERNEL MEMORY Y CPU
    TAM_MAX_SEGMENTO,
    SOLICITUD_CONTEXTO_EJECUCION,
    RESPUESTA_CONTEXTO_EJECUCION,
    SOLICITUD_INSTRUCCION,
    RESPUESTA_INSTRUCCION,
    ACTUALIZAR_CONTEXTO_EJECUCION,

    // KERNEL MEMORY Y SWAP
    ESCRITURA_EXITOSA,
    LECTURA_EXITOSA,
    ESCRIBIR_BLOQUE,
    LEER_BLOQUE,

    // KERNEL MEMORY Y KERNEL SCHEDULER
    CREAR_PROCESO,
    RESPUESTA_CREAR_PROCESO,
    CONSULTA_ESPACIO_MEMORIA,
    RESPUESTA_ESPACIO_MEMORIA,
    SUSPENDER_PROCESO,
    DES_SUSPENDER_PROCESO,
    SOLICITUD_MEM_ALLOC,
    RESPUESTA_MEM_ALLOC,
    MEMORIA_CORRUPTA,
    PETICION_COMPACTACION, // KM le manda al KS la peticion de compactacion
    FIN_COMPACTACION,  // KM le avisa al KS que finalizo la compactacion
    EJECUTAR_COMPACTACION,  // este manda KS a KM cuando las CPU estan vacías y puede iniciar la compactacion.
    
    OK_ESPACIO_MEMORIA,   // la respuesta de des suspender proceso. aca me tenes q mandar el PID. 
    ERROR_OUT_OF_MEMORY, // LO CONTRARIO A OK ESPACIO MEMORIA
    // Pone RESPUESTA_DES_SUSPENDER_PROCESO ???
    // Ademas tenes que trabajarlo en otro while, no en escuchar_kernel_memory ???
    
    SOLICITUD_MEM_FREE,
    CONFIRMACION_MEM_FREE,
    FINALIZAR_PROCESO,
    AUMENTO_MEMORIA,

} op_code;

typedef struct
{
    uint32_t pc;
    uint8_t ax;
    uint8_t bx;
    uint8_t cx;
    uint8_t dx;
    uint32_t eax;
    uint32_t ebx;
    uint32_t ecx;
    uint32_t edx;
    uint32_t si;
    uint32_t di;
} t_registros;

typedef enum
{
    NOOP,
    SET,
    MOV_IN,
    MOV_OUT,
    SUM,
    SUB,
    JNZ,
    COPY_MEM,
    MUTEX_CREATE,
    MUTEX_LOCK,
    MUTEX_UNLOCK,
    MEM_ALLOC,
    MEM_FREE,
    SLEEP,
    STDOUT,
    STDIN,
    INIT_PROC,
    EXIT,
    ERROR
} cod_instruccion;

typedef struct
{
    int size;
    void *stream;
} t_buffer;

typedef struct
{
    op_code codigo_operacion;
    t_buffer *buffer;
} t_paquete;

typedef enum
{
    KERNEL_MEMORY,
    KERNEL_SCHEDULER,
    CPU,
    IO,
    MEMORY_STICK,
    SWAP
} modulo_code;

typedef enum
{
    T_STDIN,
    T_STDOUT,
    T_SLEEP,
    INVALID_IO
} t_tipo_io;

typedef struct
{
	t_list *segmentos;
	t_registros registros;
} t_contexto_ejecucion;

typedef struct 
{
    int id;
    int base;
    int limite;
    bool esta_en_swap;
} t_segmento;


/*-------------------------------- SERVIDOR ---------------------------------*/
int iniciar_servidor(char *puerto);
int esperar_cliente(int socket_servidor);
int recibir_operacion(int socket_cliente);
void *recibir_buffer(int *size, int socket_cliente);
char *recibir_mensaje(int socket_cliente);
t_list *recibir_paquete(int socket_cliente);
char *procesar_puerto(t_config *config);

/*-------------------------------- CLIENTE ----------------------------------*/
void *serializar_paquete(t_paquete *paquete, int bytes);
int crear_conexion(char *ip, char *puerto);
void enviar_mensaje(char *mensaje, int socket_cliente);
void crear_buffer(t_paquete *paquete);
t_paquete *crear_paquete(op_code codigo);
void agregar_a_paquete(t_paquete *paquete, void *valor, int tamanio);
void enviar_paquete(t_paquete *paquete, int socket_cliente);
void eliminar_paquete(t_paquete *paquete);
void liberar_conexion(int socket_cliente);
int conectar_con_modulo(char *configIp, char *configPuerto, t_config *config);

/*-------------------------------- FUNCIONES EXTRA ----------------------------------*/

t_log *iniciar_logger(char *archivo_log, char *nombre_modulo, t_log_level level);
t_config *iniciar_config(char *nombre_config);
void error_argumentos(int argc, int cant_argumentos);
void error_config(t_config *config);
void error_log_level(char *nivel_str);
t_config *procesar_config(char *archivo_config);
t_log_level procesar_log_level(t_config *config);



#endif