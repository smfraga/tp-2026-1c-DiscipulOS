#include "../../utils/src/utils/hello.h"

typedef struct
{
	int pid;
	t_contexto_ejecucion contexto;
	t_list *instrucciones;
	bool esta_en_swap;
} t_proceso;

typedef struct
{
	int conexion;
	int id;
} conexion_cpu;

typedef struct
{
	int conexion;
	int direccion_fisica;
	int tamanio;
} t_memory_stick;

typedef struct
{
	int base;
	int tamanio;
} t_hueco;

void esperar_conexiones(int server_fd);
t_proceso *obtener_proceso(int pid);
void inicializar_contexto(t_contexto_ejecucion *contexto);
t_list *cargar_instrucciones(char *ruta_completa);
void *atender_kernel_scheduler(void *arg);
void recibir_operaciones_ks();
void crear_proceso();
void responder_espacio_memoria();
void responder_lectura_memoria();
void responder_escritura_memoria();
void responder_mem_alloc();
void suspender_proceso();
void des_suspender_proceso();
t_segmento *buscar_segmento(t_list *tabla_segmentos_proceso, int id_buscado);
void crear_segmento_nuevo(t_list *tabla_segmentos_proceso, int id, int tamanio);
void agrandar_segmento_existente(t_list *tabla_segmentos_proceso, int id, int tamanio_agrandar);
t_hueco *obtener_hueco_libre(int tamanio);
void eliminar_hueco(int base, int tamanio_segmento);
void crear_segmento(t_list *tabla_segmentos_proceso, int base, int id, int limite);
void compactar();
bool comparar_por_base(void *a, void *b);
t_hueco *implementar_algoritmo_seleccion_hueco(int tamanio);
t_hueco *best_fit(int tamanio_buscado);
t_hueco *worst_fit(int tamanio_buscado);
void *atender_cpu(void *conexion);
void recibir_operaciones_cpu(int conexion);
void responder_contexto_ejecucion(int conexion);
void actualizar_contexto_ejecucion(int conexion);
void actualizar_registros(int pid, t_registros *registros_actualizados);
void responder_instruccion(int conexion);
char *obtener_instruccion(int pid, uint32_t pc);
void *atender_memory_stick(void *conexion);
void recibir_operaciones_ms(int conexion);
int obtener_direccion_fisica();
void actualizar_hueco(int base_nuevo_ms, int tamanio_nuevo_ms);
int obtener_tamanio_total_ms();
char *leer_contenido(int direccion_fisica, int tamanio);
void escribir_contenido(int direccion_fisica, int tamanio, char *datos);
void mover_datos_fisicos(int base_vieja, int base_nueva, int tamanio);
void *atender_swap(void *arg);
void recibir_operaciones_swap();
void notificar_memoria_corrupta();
void notificar_aumento_memoria(int tamanio);
void responder_mem_free();
void finalizar_proceso();
bool hay_hueco_suficiente(int tamanio);
char *solicitar_lectura_ms(t_memory_stick *ms, int dir_local, int bytes_leer);
void solicitar_escritura_ms(t_memory_stick *ms, int dir_local, int bytes_escribir, char *datos_a_escribir);
int obtener_memoria_proceso(int pid);
bool hay_espacio(int bytes);