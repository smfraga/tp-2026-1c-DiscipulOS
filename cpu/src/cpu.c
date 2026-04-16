// CPU - fragui

#include "../../utils/src/utils/hello.h"

t_contexto_ejecucion registros;

void handshake(int id, int conexion) {
	t_paquete *paquete = crear_paquete(HANDSHAKE_CPU);
    agregar_a_paquete(paquete, &id, sizeof(int));
    enviar_paquete(paquete, conexion);
    eliminar_paquete(paquete);
}
void recibir_contexto_ejecucion(int conexion) {
	t_list* contexto = recibir_paquete(conexion);
	
	registros.pc = *(uint32_t*)list_get(contexto, 0);
	registros.ax = *(uint8_t*)list_get(contexto, 1);
	registros.bx = *(uint8_t*)list_get(contexto, 2);
	registros.cx = *(uint8_t*)list_get(contexto, 3);
	registros.dx = *(uint8_t*)list_get(contexto, 4);
	registros.eax = *(uint32_t*)list_get(contexto,5);
	registros.ebx = *(uint32_t*)list_get(contexto,6);
	registros.ecx = *(uint32_t*)list_get(contexto,7);
	registros.edx = *(uint32_t*)list_get(contexto,8);
	registros.si = *(uint32_t*)list_get(contexto,9);
	registros.di = *(uint32_t*)list_get(contexto,10);

	list_destroy_and_destroy_elements(contexto, free);

}


void solicitar_contexto_ejecucion(int pid, int conexion) {
	t_paquete *paquete = crear_paquete(SOLICITUD_CONTEXTO_EJECUCION);
	agregar_a_paquete(paquete, &pid, sizeof(int));
	enviar_paquete(paquete, conexion);
	eliminar_paquete(paquete);

	int cod_op = recibir_operacion(conexion);
	if (cod_op == RESPUESTA_CONTEXTO_EJECUCION) {
		recibir_contexto_ejecucion(conexion);
	}
}

int main(int argc, char* argv[]) {

	t_config* config;
	char *archivo_config = argv[1];
	int id = atoi(argv[2]);

	config = iniciar_config(archivo_config);
	if (config == NULL)
	{
		printf("No se pudo encontrar el config \n");
		abort();
	}

	char* nivel_str = config_get_string_value(config, "LOG_LEVEL");
    if (nivel_str == NULL) {
        printf("ERROR: No se encontro LOG_LEVEL en el archivo config.\n");
        abort();
    }
    t_log_level log_level = log_level_from_string(nivel_str);

	char *archivo_log = string_from_format("cpu%d.log", id);
	char *nombre_modulo = string_from_format("CPU%d", id);

	logger = iniciar_logger(archivo_log, nombre_modulo, log_level);
	free(archivo_log);
	free(nombre_modulo);

	int conexion_kernel_memory = conectarConModulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config);
	int conexion_kernel_scheduler = conectarConModulo("IP_KERNEL_SCHEDULER", "PUERTO_KERNEL_SCHEDULER", config);
	int conexion_memory_stick = conectarConModulo("IP_MEMORY_STICK", "PUERTO_MEMORY_STICK", config);
	log_debug(logger, "CPU %d conectada y esperando", id);

	handshake(id, conexion_kernel_memory);
	handshake(id, conexion_kernel_scheduler);
	handshake(id, conexion_memory_stick);
	
	log_debug(logger, "Esperando a recibir ordenes para ejecutar procesos...");
	while(1) {
		int cod_op = recibir_operacion(conexion_kernel_scheduler);

        switch (cod_op) {
            case EJECUTAR_PROCESO:
                t_list* paquete_pid = recibir_paquete(conexion_kernel_scheduler);
                int pid = *(int*)list_get(paquete_pid, 0);
                list_destroy_and_destroy_elements(paquete_pid, free);

                log_debug(logger, "Orden recibida: Ejecutar PID %d", pid);
                solicitar_contexto_ejecucion(pid, conexion_kernel_memory);
				break;
			case -1:
				log_error(logger, "Se perdió la conexión con el Kernel Scheduler.");
                break;
            default:
                log_warning(logger, "Operación desconocida del Kernel Scheduler.");
                break;
        }
	}

	liberar_conexion(conexion_kernel_memory);
    liberar_conexion(conexion_kernel_scheduler);
    liberar_conexion(conexion_memory_stick);
    log_destroy(logger);
    config_destroy(config);

    return 0;
}