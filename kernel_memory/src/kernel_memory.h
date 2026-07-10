#include "../../utils/src/utils/hello.h"

typedef struct {
    int id_segmento;
    t_list *bloques;
} t_swap_segmento;

typedef struct
{
	int pid;
	t_contexto_ejecucion contexto;
	t_list *instrucciones;
	bool esta_en_swap;
	t_list *tabla_swap_segmentos;
} t_proceso;

typedef struct
{
	int conexion;
	int direccion_fisica;
	int tamanio;
	char *ip;
	char *puerto;
	int id;
	pthread_mutex_t mutex_ms;
	sem_t sem_lectura;
	sem_t sem_escritura;
	char *buffer_lectura;
} t_memory_stick;

typedef struct
{
	int base;
	int tamanio;
} t_hueco;

typedef struct {
    int pid;
    bool esta_pendiente;
	int id_segmento;
	int tamanio;
} t_compactacion_pendiente;

/*---------------------------------------------------MAIN-------------------------------------------------------------*/
int main(int argc, char *argv[]);
void esperar_conexiones(int server_fd, int server_nuevos_memory_sticks_fd);

/*---------------------------------------------------KERNEL SCHEDULER-------------------------------------------------------------*/
void *atender_kernel_scheduler(void *arg);
void recibir_operaciones_ks();
void crear_proceso();
void inicializar_contexto(t_contexto_ejecucion *contexto);
t_list *cargar_instrucciones(char *ruta_completa);
int obtener_memoria_proceso(int pid);
bool hay_espacio(int bytes);
void responder_lectura_memoria();
char *leer_contenido(int direccion_fisica, int tamanio_leer);
t_memory_stick *obtener_memory_stick(int direccion_fisica);
int traducir_direccion_logica_a_fisica(int pid, int direccion_logica, int tamanio);
void responder_escritura_memoria(int conexion);
void escribir_contenido(int direccion_fisica, int tamanio_escribir, char *datos);
void responder_mem_alloc();
void ejecutar_compactacion();
bool crear_segmento_nuevo(t_list *tabla_segmentos_proceso, int id, int tamanio);
void crear_nuevo_hueco(int base, int tamanio);
bool ordenar_huecos_por_base(void *a, void *b);
void consolidar_huecos();
t_segmento *buscar_segmento(t_list *tabla_segmentos_proceso, int id_buscado);
t_hueco *obtener_hueco_libre(int tamanio);
bool hay_hueco_suficiente(int tamanio);
void compactar();
bool comparar_por_base(void *a, void *b);
void mover_datos_fisicos(int base_vieja, int base_nueva, int tamanio);
t_hueco *implementar_algoritmo_seleccion_hueco(int tamanio);
t_hueco *best_fit(int tamanio_buscado);
t_hueco *worst_fit(int tamanio_buscado);
void eliminar_hueco(int base, int tamanio_segmento);
void crear_segmento(t_list *tabla_segmentos_proceso, int base, int id, int limite);
void responder_mem_free();
void suspender_proceso();
void des_suspender_proceso();
void finalizar_proceso();
void liberar_segmento(t_segmento *seg_a_eliminar);
void liberar_instrucciones(t_proceso *proceso);
void destruir_proceso_total(t_proceso *proceso);

/*---------------------------------------------------CPU-------------------------------------------------------------*/
void *atender_cpu(void *conexion);
void recibir_operaciones_cpu(int conexion);
void responder_contexto_ejecucion(int conexion);
void actualizar_contexto_ejecucion(int conexion);
void actualizar_registros(int pid, t_registros *registros_actualizados);
void responder_instruccion(int conexion);
t_proceso *obtener_proceso(int pid);
char *obtener_instruccion(int pid, uint32_t pc);

/*---------------------------------------------------MEMORY STICK-------------------------------------------------------------*/
void *atender_memory_stick(void *conexion);
void notificar_aumento_memoria();
void notificar_nuevo_memory_stick(t_memory_stick *ms);
void actualizar_hueco(int base_nuevo_ms, int tamanio_nuevo_ms);
int obtener_direccion_fisica();
void notificar_memoria_corrupta();
int obtener_tamanio_total_ms();
void recibir_operaciones_ms(t_memory_stick *ms);
void *pedir_lectura_memory_stick(t_memory_stick *ms, int direccion_fisica, int tamanio);
bool pedir_escritura_memory_stick(t_memory_stick *ms, int direccion_fisica, int tamanio, void *contenido);

/*---------------------------------------------------SWAP-------------------------------------------------------------*/
void *atender_swap(void *arg);
void recibir_operaciones_swap();