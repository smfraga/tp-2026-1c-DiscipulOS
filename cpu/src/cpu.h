#include "../../utils/src/utils/hello.h"

t_registros registros;

void handshake(int id, int conexion);
void recibir_contexto_ejecucion(int conexion);
void solicitar_contexto_ejecucion(int pid, int conexion);
char* etapa_fetch_instruccion(int pid, uint32_t pc, int conexion);
cod_instruccion obtener_instruccion(char* operacion);
char** etapa_decode_instruccion(char* instruccion, cod_instruccion* instruccion_code);
bool etapa_execute_instruccion(char** instruccion_parseada, cod_instruccion instruccion_code, int pid, bool* pc_modificado, int conexion_kernel_memory, int conexion_kernel_scheduler);
void ejecutar_ciclo_instruccion(int pid, int conexion_kernel_memory, int conexion_kernel_scheduler);