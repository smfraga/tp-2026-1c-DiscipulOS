#include "../../utils/src/utils/hello.h"

t_list *lista_conexiones_cpu;
t_list *lista_conexiones_ms;
int conexion_ks;
int conexion_swap;
t_list *lista_procesos;
char *scripts_basepath;
t_config *config;
pthread_mutex_t mutex_lista_procesos;

typedef struct
{
	t_list *segmentos;
	t_registros registros;
} t_contexto_ejecucion;

typedef struct
{
	int pid;
	t_contexto_ejecucion contexto;
	t_list *instrucciones;
} t_pcb;

typedef struct
{
	int conexion;
	int id;
} conexion_cpu;

typedef struct
{
	int conexion;
	char *direccion_memoria;
} conexion_ms;

t_pcb *buscar_proceso(int pid);
void recibir_operaciones_cpu(int conexion);
t_list *cargar_instrucciones(char *ruta_completa);
void inicializar_registros(t_pcb *nuevo_pcb);
void inicializar_nuevo_proceso(int pid_recibido, char *nombre_archivo);
void recibir_operaciones_ks(int conexion);
void *atender_cpu(void *arg);
void *atenderMemoryStick(void *arg);
void *atenderSwap(void *arg);
void *atenderKernelScheduler(void *arg);
void esperar_conexiones(int server_fd);
