#include "../../utils/src/utils/hello.h"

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
} t_proceso;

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

t_proceso *buscar_proceso(int pid);
void recibir_operaciones_cpu(int conexion);
t_list *cargar_instrucciones(char *ruta_completa);
void inicializar_contexto(t_contexto_ejecucion *contexto);
void inicializar_nuevo_proceso(int pid_recibido, char *nombre_archivo);
void recibir_operaciones_ks(int conexion);
void *atender_cpu(void *arg);
void *atender_memory_stick(void *arg);
void *atender_swap(void *arg);
void *atender_kernel_scheduler(void *arg);
void esperar_conexiones(int server_fd);
char *obtener_instruccion(int pid, int pc);
t_contexto_ejecucion obtener_contexto_ejecucion(int pid);
char *obtener_contenido(int direccion_memoria, int tamanio);
int obtener_espacio_memoria();
bool escribir_contenido(int direccion_memoria, int tamanio, char *datos);