#include "../../utils/src/utils/hello.h"

extern t_list *lista_conexiones_cpu;
extern t_list *lista_conexiones_io;
extern t_list *lista_procesos;
extern int index_pid;
extern sem_t sem_hay_en_estado_new;
extern pthread_mutex_t mutex_lista_procesos;
extern t_queue *estado_new;
extern bool compactacion_en_curso;
extern t_list *estado_ready;
extern pthread_mutex_t mutex_estado_ready;
extern sem_t sem_ready;

extern int conexion_kernel_memory;

extern pthread_t hilo_pcp;
extern pthread_t hilo_plp;
extern pthread_t hilo_memory;

extern pthread_mutex_t mutex_lista_cpu;
extern pthread_mutex_t mutex_conexion_memory;

extern sem_t sem_cpus_libres;
extern char *algoritmo_planificacion;
extern int quantum_rr;
extern pthread_mutex_t mutex_lista_io;

extern t_list *estado_block;
extern t_list *estado_susp_block;
extern t_list *estado_susp_ready;

extern pthread_mutex_t mutex_estado_block;
extern pthread_mutex_t mutex_estado_susp_block;
extern pthread_mutex_t mutex_estado_susp_ready;
extern t_list *lista_mutex;
extern pthread_mutex_t mutex_lista_mutex;

extern int indice_des_suspension;
extern int suspension_timeout;
extern int contador_suspensiones;

extern t_list **colas_cmn;
extern char **algoritmos_cmn;
extern int cantidad_colas_cmn;
extern bool desalojo_habilitado;

extern t_list *lista_procesos;
extern pthread_mutex_t mutex_lista_procesos;

typedef struct
{
    int pid;
    int id_bloqueo_esperado;
} t_args_suspension;

typedef struct
{
    int id_cpu;
    int socket_cpu;
    int conexion_int;
    int pid_esperado;
} t_args_quantum;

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
    int ticket_suspension;
    int prioridad_original;
    int id_bloqueo;
    int tamanio_io_pendiente;
    bool tiene_escritura_pendiente;
    int dir_logica_pendiente;
    int tam_pendiente;
    char *texto_pendiente;
} t_proceso;

typedef struct
{
    t_proceso *proceso;
    op_code operacion;
    int tiempo_sleep;
    int direccion_logica;
    int tamanio;
    char *texto_a_imprimir;
    char *nombre_interfaz;
} t_peticion_io;

typedef struct
{
    int conexion;
    t_tipo_io tipo;
    bool ocupada;
    t_peticion_io *peticion_actual;
    t_queue *cola_peticiones;
} conexion_io;

typedef struct
{
    int conexion;
    int conexion_int;
    int id;
    bool ocupada;
    bool esperando_respuesta_memoria;
    t_proceso *proceso_actual;
} conexion_cpu;

typedef struct
{
    int *conexion;
    int *conexion_int;
} args_con_cpu;

typedef struct
{
    char *nombre;
    int owner_pid;
    t_queue *cola_bloqueados;
} t_mutex;

// Firmas
t_mutex *buscar_mutex_por_nombre(char *nombre);
void *atender_cpu(void *arg);
void *atender_io(void *arg);
void esperar_conexiones(int server_fd, int server_interrupciones_fd);
void handshake(int pid0, int conexion);
void destruir_proceso(void *elemento);
void crear_proceso(char *nombre_archivo, int prioridad);
void recibir_operaciones_cpu(int conexion, int id_cpu);
void procesar_syscall(cod_instruccion syscall, int pid, int conexion, int id_cpu, t_list *paquete);
void *planificador_largo_plazo(void *arg);
void *escuchar_kernel_memory(void *arg);
void *planificador_corto_plazo(void *arg);
void agregar_cpu_a_lista(conexion_cpu *);
void sacar_cpu_de_lista_por_id(int id_cpu);
int obtener_grado_multiprocesamiento_actual();
void enviar_nuevo_proceso_a_km(t_proceso *proceso);
void marcar_cpu_libre(int id_cpu);
int obtener_y_ocupar_cpu(int *id_cpu, int *conexion_int, t_proceso *proceso);
t_proceso *obtener_siguiente_proceso_ready();
t_proceso *liberar_cpu_y_obtener_proceso(int id_cpu);
void *hilo_cronometro_rr(void *args);
void registrar_nuevo_io(int socket, t_tipo_io tipo);
void recibir_respuestas_io(int socket);
void mandar_o_encolar_io(t_peticion_io *nueva_peticion);
void despachar_siguiente_peticion_io(conexion_io *io);
void *hilo_cronometro_suspension(void *args);
void remover_proceso_de_lista_por_pid(t_list *lista, int pid);
void gestionar_fin_de_io(t_proceso *proceso);
t_mutex *buscar_mutex_por_nombre(char *nombre);
bool mayor_prioridad(void *a, void *b);
void evaluar_des_suspension();
void *hilo_esperar_cpus_y_compactar(void *arg);
void terminar_proceso(int pid, int id_cpu, t_list *paquete);
void terminar_proceso_segfault(int pid, int id_cpu, t_list *paquete);
void finalizar_proceso_por_bsod(t_proceso *p);
void encolar_en_ready(t_proceso *proceso, bool al_principio);