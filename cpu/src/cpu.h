#include "../../utils/src/utils/hello.h"

t_registros registros;
bool cpu_activa = true;
pthread_mutex_t mutex_cpu;
int pid_a_ejecutar = -1;
int pid_en_ejecucion = -1;
bool interrupcion_pendiente = false;
op_code motivo_actual_interrupcion;
int conexion_kernel_memory;
int conexion_nuevos_memory_sticks;
int conexion_kernel_scheduler;
int conexion_interrupciones;
t_config *config_cpu;
int id_cpu;

uint32_t tamanio_maximo_segmento = 0;
typedef struct
{
    int id;
    int tamanio;
    int base_fisica;       
} t_segmento_cpu;

typedef struct {
    int id;
    int base_fisica_global;
    int tamanio;
    char* ip;
    char* puerto;
    int socket;
} t_memory_stick;

t_list* tabla_memory_sticks;
pthread_mutex_t mutex_conexiones_ms;

t_list *tabla_segmentos_actual;
pthread_mutex_t mutex_tabla_segmentos;


// ----------------------------FUNCIONES----------------------------------
// ---------------------------- INICIALIZACIÓN Y CONEXIONES ----------------------------------
void inicializar_cpu(char* archivo_config);
void conectar_modulos();
void apagar_cpu();
void handshake(int conexion);
void recibir_tamanio_maximo_segmento();
void recibir_memory_sticks();
void informar_disponibilidad_cpu();
void *escuchar_nuevos_memory_sticks(void *arg);
void *escuchar_interrupciones(void *arg);

// ---------------------------- AUXILIARES ----------------------------------
void destruir_segmento(void* segmento);
void destruir_conexion_ms(void* conexion);
char *obtener_nombre_interrupcion(op_code motivo);

// ---------------------------- REGISTROS E INSTRUCCIONES ----------------------------------
uint32_t leer_registro(char* nombre_registro);
void escribir_registro(char* nombre_registro, uint32_t valor);
int obtener_tamanio_registro(char* nombre_registro);
void ejecutar_instruccion_set(char* registro, char* valor);
void ejecutar_instruccion_sum(char* registro_destino, char* registro_origen);
void ejecutar_instruccion_sub(char* registro_destino, char* registro_origen);
bool ejecutar_instruccion_jnz(char* registro, char* instruccion);
bool ejecutar_instruccion_mov_in(char* registro_datos);
bool ejecutar_instruccion_mov_out(char* registro_datos);
bool ejecutar_instruccion_copy_mem(char* registro_tamanio);

// ---------------------------- MMU Y MEMORIA ----------------------------------
t_segmento_cpu* buscar_segmento(int num_segmento);
t_memory_stick *buscar_memory_stick(int direccion_fisica_global);
int traducir_y_validar_direccion(int direccion_logica, int tamanio_operacion);
void *pedir_lectura_memory_stick(int socket_ms, int direccion_local, int tamanio);
bool pedir_escritura_memory_stick(int socket_ms, int direccion_local, int tamanio, void* contenido);
bool mmu_leer_memoria(int direccion_logica, int tamanio_a_leer, void* contenido_destino); 
bool mmu_escribir_memoria(int direccion_logica, int tamanio_a_escribir, void* contenido_a_escribir);

// ---------------------------- SYSCALLS ----------------------------------
t_paquete *iniciar_paquete_syscall(int pid, cod_instruccion syscall);
void enviar_syscall_mutex(int pid, cod_instruccion syscall, char *nombre_mutex);
void enviar_syscall_mem_alloc(int pid, int id_segmento, int tamanio);
void enviar_syscall_mem_free(int pid, int id_segmento);
void enviar_syscall_sleep(int pid, int tiempo);
void enviar_syscall_io(int pid, cod_instruccion syscall, int direccion_logica, int tamanio_io);
void enviar_syscall_init_proc(int pid, char* path_archivo, int prioridad);
void enviar_syscall_exit(int pid);
void enviar_syscall(int pid, cod_instruccion syscall, char **instruccion_parseada); 
void procesar_salida_syscall(int pid, cod_instruccion instruccion_code, char **instruccion_parseada, bool *pc_modificado);

// ---------------------------- CICLO DE INSTRUCCIÓN ----------------------------------
void loggear_estado_registros(int pid);
void recibir_contexto_ejecucion(t_registros *registros_actualizados);
void solicitar_contexto_ejecucion(int pid);
char* etapa_fetch_instruccion(int pid, uint32_t pc);
cod_instruccion obtener_instruccion(char* operacion);
char** etapa_decode_instruccion(char* instruccion, cod_instruccion *instruccion_code);
void enviar_contexto_ejecucion(int pid);
bool etapa_execute_instruccion(char** instruccion_parseada, cod_instruccion instruccion_code, int pid, bool* pc_modificado);
op_code etapa_check_interruption(int pid);
void devolver_pid(int pid, op_code motivo);
void ejecutar_ciclo_instruccion(int pid, int check_interrupcion);
void ciclo_principal();