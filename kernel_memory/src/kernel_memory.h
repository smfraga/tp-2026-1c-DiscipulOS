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
	char *direccion_fisica;
} conexion_ms;

// Generales

void esperar_conexiones(int server_fd);
t_proceso *buscar_proceso(int pid);
void inicializar_contexto(t_contexto_ejecucion *contexto);
t_list *cargar_instrucciones(char *ruta_completa);

// Kernel Scheduler

void *atender_kernel_scheduler(void *arg);
void recibir_operaciones_ks();
void crear_proceso();
void responder_espacio_memoria();
int obtener_espacio_memoria(int espacio_memoria);
void responder_lectura_memoria();
char *leer_contenido(int direccion_fisica, int tamanio);
void responder_escritura_memoria();
bool escribir_contenido(int direccion_fisica, int tamanio, char *datos);

// CPU

void *atender_cpu(void *conexion);
void recibir_operaciones_cpu(int conexion);
void responder_contexto_ejecucion(int conexion);
t_contexto_ejecucion obtener_contexto_ejecucion(int pid);
void actualizar_contexto_ejecucion(int conexion);
void actualizar_registros(int pid, t_registros *registros_actualizados);
void responder_instruccion(int conexion);
char *obtener_instruccion(int pid, uint32_t pc);

// Memory Stick

void *atender_memory_stick(void *conexion);
void recibir_operaciones_ms(int conexion);

// Swap

void *atender_swap(void *arg);
void recibir_operaciones_swap();