#include "../../utils/src/utils/hello.h"

t_registros registros;
bool cpu_activa = true;
pthread_mutex_t mutex_cpu;
int pid_a_ejecutar = -1;
int pid_en_ejecucion = -1;
bool interrupcion_pendiente = false;
op_code motivo_actual_interrupcion;

typedef struct
{
    int id_segmento;
    uint32_t base_logica;
    uint32_t tamanio;
    char* ip_memory_sticks;
    char* puerto_memory_sticks; 
    uint32_t base_fisica;       
} t_segmento;

typedef struct {
    char* ip;
    char* puerto;
    int socket;
} t_conexion_ms;

t_list* conexiones_memory_sticks;
pthread_mutex_t mutex_conexiones_ms;

t_list *tabla_segmentos_actual;
pthread_mutex_t mutex_tabla_segmentos;

void handshake(int id, int conexion);
void informar_disponibilidad_cpu(int conexion_kernel_scheduler, int id);
void* escuchar_interrupciones(void* arg);
void recibir_contexto_ejecucion(int conexion, t_registros* registros_actualizados);
void solicitar_contexto_ejecucion(int pid, int conexion);
char* etapa_fetch_instruccion(int pid, uint32_t pc, int conexion);
cod_instruccion obtener_instruccion(char* operacion);
char** etapa_decode_instruccion(char* instruccion, cod_instruccion* instruccion_code);
uint32_t leer_registro(char* nombre_registro);
void escribir_registro(char* nombre_registro, uint32_t valor);
void ejecutar_instruccion_set(char* registro, char* valor);
void ejecutar_instruccion_sum(char* registro_destino, char* registro_origen);
void ejecutar_instruccion_sub(char* registro_destino, char* registro_origen);
bool ejecutar_instruccion_jnz(char* registro, char* instruccion);
bool ejecutar_instruccion_mov_in(char* registro);
void enviar_contexto_ejecucion(int pid, int conexion_kernel_memory);
void enviar_syscall(int pid, int conexion_kernel_memory, cod_instruccion syscall, char** instruccion_parseada);
void loggear_estado_registros(int pid);
bool etapa_execute_instruccion(char** instruccion_parseada, cod_instruccion instruccion_code, int pid, bool* pc_modificado, int conexion_kernel_memory, int conexion_kernel_scheduler);
op_code etapa_check_interruption(int pid);
void devolver_pid(int pid, int conexion_kernel_scheduler, op_code motivo);
void ejecutar_ciclo_instruccion(int pid, int conexion_kernel_memory, int conexion_kernel_scheduler);
void ciclo_principal(int conexion_kernel_scheduler, int conexion_kernel_memory, int id);