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

	log_debug(logger, "Solicitud del contexto de ejecución del PID %d realizada", pid);

	int cod_op = recibir_operacion(conexion);
	if (cod_op == RESPUESTA_CONTEXTO_EJECUCION) {
		recibir_contexto_ejecucion(conexion);
	}
}

char* etapa_fetch_instruccion(int pid, uint32_t pc, int conexion) {
	log_info(logger, "## PID: %d - FETCH - Program Counter: %u", pid, pc);
	t_paquete* paquete = crear_paquete(SOLICITUD_INSTRUCCION);
	agregar_a_paquete(paquete, &pid, sizeof(int));
	agregar_a_paquete(paquete, &pc, sizeof(uint32_t));
	enviar_paquete(paquete, conexion);
	eliminar_paquete(paquete);

	log_debug(logger, "Solicitud de instruccion a ejecutar del proceso (PID %d, PC %u) realizada", pid, pc);

	int cod_op = recibir_operacion(conexion);
	if (cod_op == RESPUESTA_INSTRUCCION) {
		t_list* paquete_recibido = recibir_paquete(conexion);
		// asumiendo que el kernel memory manda un string con la instruccion
		char* instruccion_recibida = (char*)list_get(paquete_recibido, 0);
		// se hace una copia de la instruccion recibida para poder destruir la lista de forma segura
		// lo que hace strdup es medir instruccion_recibida, hacer un nuevo malloc con su tamaño, y copia todo el contenido a ese lugar
		// si no usara strdup, el puntero instruccion_recibida quedaria apuntando a basura despues de destruir la lista
		// con strup se hace una copia de la instruccion que queda en un lugar seguro de la memoria que no se borra al destruir la lista
		char* instruccion = strdup(instruccion_recibida);
		
		list_destroy_and_destroy_elements(paquete_recibido, free);
		log_debug(logger, "PID %d - FETCH - Instruccion recibida: [%s]", pid, instruccion);
		return instruccion;
	} else {
		log_error(logger, "PID %d - FETCH - No se recibio la instruccion correctamente", pid);
		return NULL;
	}
}

cod_instruccion filtrar_instruccion(char* operacion) {
    if (strcmp(operacion, "NOOP") == 0) return NOOP;
    if (strcmp(operacion, "SET") == 0) return SET;
    if (strcmp(operacion, "MOV_IN") == 0) return MOV_IN;
    if (strcmp(operacion, "MOV_OUT") == 0) return MOV_OUT;
    if (strcmp(operacion, "SUM") == 0) return SUM;
    if (strcmp(operacion, "SUB") == 0) return SUB;
    if (strcmp(operacion, "JNZ") == 0) return JNZ;
    if (strcmp(operacion, "COPY_MEM") == 0) return COPY_MEM;
    if (strcmp(operacion, "MUTEX_CREATE") == 0) return MUTEX_CREATE;
    if (strcmp(operacion, "MUTEX_LOCK") == 0) return MUTEX_LOCK;
    if (strcmp(operacion, "MUTEX_UNLOCK") == 0) return MUTEX_UNLOCK;
    if (strcmp(operacion, "MEM_ALLOC") == 0) return MEM_ALLOC;
    if (strcmp(operacion, "MEM_FREE") == 0) return MEM_FREE;
    if (strcmp(operacion, "SLEEP") == 0) return SLEEP;
    if (strcmp(operacion, "STDOUT") == 0) return STDOUT;
    if (strcmp(operacion, "STDIN") == 0) return STDIN;
    if (strcmp(operacion, "INIT_PROC") == 0) return INIT_PROC;
    if (strcmp(operacion, "EXIT") == 0) return EXIT;

	log_error(logger, "Instruccion no reconocida: [%s]", operacion);
    return ERROR; 
}

char** etapa_decode_instruccion(char* instruccion, cod_instruccion* instruccion_code) {
	char** instruccion_parseada = string_split(instruccion, " ");
	// al parsear la instruccion, se separa la orden de los argumentos de la instruccion
	// se usa char** debido a que cada argumento que se mete en el array de string_split es un char*
	char* operacion = instruccion_parseada[0];
	// el primer elemento de la instruccion parseada va a ser la operacion a ejecutar
	*instruccion_code = filtrar_instruccion(operacion);
	return instruccion_parseada;
}

void ejecutar_ciclo_instruccion(int pid, int conexion_kernel_memory, int conexion_kernel_scheduler) {
	// se comienza el ciclo de instruccion 
	bool proceso_ejecutando = true;
	while(proceso_ejecutando) {
		// 1 - Etapa FETCH
		char* instruccion = etapa_fetch_instruccion(pid, registros.pc, conexion_kernel_memory);
		if(instruccion == NULL) {
			break;
		}
			
		// 2 - Etapa DECODE
		cod_instruccion instruccion_code;
		char** instruccion_parseada = etapa_decode_instruccion(instruccion, &instruccion_code);

		// bool traduccion_direccion = requiere_traduccion_direccion(operacion);
		// se verifica si la instruccion requiere de una traduccion de direccion logica a direccion fisica
		/*
		plantear como se implementaria la traduccion en el caso que sea necesario
		*/
		// 3 - Etapa EXECUTE
		bool pc_modificado = false;
		// debido a que se debe actualizar el pc sumandole 1 siempre y cuando el pc no haya sido modificado por la instruccion a ejecutar, declaro un flag pc_modificado
	
		switch(instruccion_code) {
			case NOOP:
				log_debug(logger, "Ejecutando instruccion NOOP - PID %d", pid);
				break;
			case SET:
				log_debug(logger, "Ejecutando instruccion SET %s %s - PID %d", instruccion_parseada[1], instruccion_parseada[2], pid);
				// ejecutar_instruccion_set(instruccion_parseada[1], instruccion_parseada[2]);
				break;
			case MOV_IN:
				log_debug(logger, "Ejecutando instruccion MOV_IN %s - PID %d", instruccion_parseada[1], pid);
				// implementar como ejecutar la instruccion mov_in
				break;
			case MOV_OUT:
				log_debug(logger, "Ejecutando instruccion MOV_OUT %s - PID %d", instruccion_parseada[1], pid);
				// implementar como ejecutar la instruccion mov_out
				break;
			case SUM:
				log_debug(logger, "Ejecutando instruccion SUM %s %s - PID %d", instruccion_parseada[1], instruccion_parseada[2], pid);
				// ejecutar_instruccion_sum(instruccion_parseada[1], instruccion_parseada[2]);
				break;
			case SUB:
				log_debug(logger, "Ejecutando instruccion SUB %s %s - PID %d", instruccion_parseada[1], instruccion_parseada[2], pid);
				// ejecutar_instruccion_sub(instruccion_parseada[1], instruccion_parseada[2]);
				break;
			case JNZ:
				log_debug(logger, "Ejecutando instruccion JNZ %s %s - PID %d", instruccion_parseada[1], instruccion_parseada[2], pid);
				// implementar como ejecutar la instruccion jnz
				break;
			case COPY_MEM:
				log_debug(logger, "Ejecutando instruccion COPY_MEM %s - PID %d", instruccion_parseada[1], pid);
				// implementar como ejecutar la instruccion copy_mem
				break;
			case MUTEX_CREATE:
    		case MUTEX_LOCK:
    		case MUTEX_UNLOCK:
    		case MEM_ALLOC:
    		case MEM_FREE:
    		case SLEEP:
    		case STDOUT:
    		case STDIN:
			case INIT_PROC:
			case EXIT:
				log_debug(logger, "jecutando Syscall: %s - PID %d", instruccion_parseada[0], pid);
				// implementar como enviarle el contexto y la syscall al Kernel Scheduler
				proceso_ejecutando = false;
				break;
			case ERROR:
			default:
				log_error(logger, "PID: %d - Instrucción desconocida o inválida", pid);
 				proceso_ejecutando = false;
    			break;
		}

		if (!pc_modificado && proceso_ejecutando) {
			registros.pc++;
		}

		string_array_destroy(instruccion_parseada);
		free(instruccion);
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

	// cada CPU tiene su propio archivo log independiente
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
				// se recibe el PID del proceso que el Kernel Scheduler pretende ejecutar con su planificacion
                t_list* paquete_pid = recibir_paquete(conexion_kernel_scheduler);
                int pid = *(int*)list_get(paquete_pid, 0);
                list_destroy_and_destroy_elements(paquete_pid, free);

                log_debug(logger, "Orden recibida: Ejecutar PID %d", pid);
				// se solicita al Kernel Memory el contexto de ejecucion del proceso a ejecutar en base al PID recibido
                solicitar_contexto_ejecucion(pid, conexion_kernel_memory);
				// se realiza la ejecucion del ciclo de instruccion al obtener el contexto de ejecucion
				ejecutar_ciclo_instruccion(pid, conexion_kernel_memory, conexion_kernel_scheduler);
	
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