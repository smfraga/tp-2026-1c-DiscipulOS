#include "../../utils/src/utils/hello.h"

extern t_list *lista_conexiones_cpu;
extern t_list *lista_conexiones_io;
extern t_list *lista_procesos;
extern int index_pid;
extern sem_t sem_hay_en_estado_new;
extern pthread_mutex_t mutex_lista_procesos;
extern t_queue *estado_new;

extern t_list *estado_ready;
extern pthread_mutex_t mutex_estado_ready;
extern sem_t sem_ready;

extern int conexion_kernel_memory;

extern pthread_t hilo_pcp;
extern pthread_t hilo_plp;
extern pthread_t hilo_memory;

extern pthread_mutex_t mutex_lista_cpu;
extern pthread_mutex_t mutex_conexion_memory;

typedef struct
{
    int conexion;
    int id;
    bool ocupada;
} conexion_cpu;

typedef enum
{
    NEW,
    READY,
    EXEC,
    SUSP_READY,
    SUSP_BLOCK,
    ESTADO_EXIT,
    BLOCK
} t_estado_proc;

typedef struct
{
    int pid;
    char *path;
    int prioridad;
    t_estado_proc estado;
} t_proceso;

void *atender_cpu(void *arg);
void *atender_io(void *arg);
void esperar_conexiones(int server_fd);
void handshake(char *pid0, int conexion);
void destruir_proceso(void *elemento);
void crear_proceso(char *nombre_archivo, int prioridad);
void recibir_operaciones_cpu(int conexion, int id_cpu);
void *planificador_largo_plazo(void *arg);
void *escuchar_kernel_memory(void *arg);
void *planificador_corto_plazo(void *arg);
void agregar_cpu_a_lista(conexion_cpu*);
void sacar_cpu_de_lista_por_id(int id_cpu);
int obtener_grado_multiprocesamiento_actual();
void enviar_nuevo_proceso_a_km(t_proceso *proceso);
void marcar_cpu_libre(int id_cpu);